from amscjobmanager.manager_config import readManagerConfigFile, setupManager
from amscjobmanager.manager_config_models import ManagerConfig
from amscjobmanager.actions_base import ComputeActionBase
from amscjobmanager.compute_actions import ExecuteBatchScriptComputeAction
from amscjobmanager.api_general import executeBatchJobCompat
from amscjobmanager.manager import WorkflowManager
from amscjobmanager.action_manager import ActionStatus
from amscjobmanager.local_api import setStatusManagerDatabasePath
import sys
from dataclasses import dataclass
from pydantic import TypeAdapter
import time

@dataclass
class TestComputeAction(ComputeActionBase):
    toprint: str
    rundir: str

    def _getDetailedActionInfo(self) -> dict:
        """Return all declared Python dataclass fields, including toprint/rundir (str); take no arguments."""
        return TypeAdapter(type(self)).dump_python(self, mode='python')

    def initiateAction(self, workflow_id, name: str | None = None)->str:
        script_body = f"""
echo "{self.toprint}"
sleep 20
""" 
        return executeBatchJobCompat(self.machine, script_body, nodes=1, ranks_per_node=1, gpus_per_rank=0,  time=self.time, queue=self.queue, account=self.account, job_run_dir=self.rundir, exclusive=True, allow_unsafe=False, name=name)

#########################################################################

if len(sys.argv) != 2:
    template_path = ManagerConfig.write_template_json()
    raise SystemExit(
        "Usage: python3 test/live/iri/test_local.py <manager-config.json>\n"
        f"Configuration template available at {template_path}"
    )

config = readManagerConfigFile(sys.argv[1])
print(type(config))
setupManager(config)
setStatusManagerDatabasePath(None) #disable the local job database for this test

man = WorkflowManager(poll_freq=2)
man.start()

with man as jd:
    #workflow_id = jd.enqueueWorkflow([ TestComputeAction(machine="local", account="", queue="", time=600, rundir=config.sandbox_directories["local"][0], toprint="Hello world!") ])
    workflow_id = jd.enqueueWorkflow( ExecuteBatchScriptComputeAction(machine="local", account="", queue="", time=600, nodes=1, ranks_per_node=1, gpus_per_rank=0, rundir=config.sandbox_directories["local"][0], script_body = """
echo "Hello World!"
sleep 20
""") )
    
status = None
while status != ActionStatus.COMPLETED:
    with man as jd:
        status = jd.workflowStatus(workflow_id)
    print("MAIN THREAD POLL", status)
    time.sleep(2)

man.stop()

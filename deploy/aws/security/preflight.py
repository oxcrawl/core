#!/usr/bin/env python3
"""Run bounded no-frontier probes on the dedicated production signer host."""
import copy
import json
import time
from ops import aws,load,save


def main():
    task=copy.deepcopy(load("candidate-signer-task.json"))
    task["family"]="oxcrawl-signer-preflight"
    container=task["containerDefinitions"][0]
    container["cpu"]=256;container["memory"]=512
    container.pop("healthCheck",None)
    container.pop("portMappings",None)
    reference=aws("ecs","register-task-definition",payload=task)["taskDefinition"]["taskDefinitionArn"]
    results={}
    for command in ["probe-io","probe-signing-io","probe-signing"]:
        run=aws("ecs","run-task",payload={"cluster":"oxcrawl-signing","taskDefinition":reference,"count":1,"launchType":"EC2",
            "startedBy":"approved-security-preflight","overrides":{"containerOverrides":[{"name":"signer","command":[command]}]}})
        save(command+"-run.json",run)
        if run.get("failures") or not run.get("tasks"):raise RuntimeError("canary placement failed")
        arn=run["tasks"][0]["taskArn"]
        deadline=time.monotonic()+300
        while time.monotonic()<deadline:
            state=aws("ecs","describe-tasks","--cluster","oxcrawl-signing","--tasks",arn)["tasks"][0]
            save(command+"-task.json",state)
            if state["lastStatus"]=="STOPPED":
                if any(c.get("exitCode")!=0 for c in state["containers"]):raise RuntimeError(command+" mandatory canary failed; inspect private task/logs")
                results[command]={"task":arn,"exit_code":0,"image":container["image"]};break
            time.sleep(3)
        else:raise TimeoutError(command)
        print(json.dumps({"probe":command,"exit_code":0}),flush=True)
    save("production-preflight.json",results)


if __name__=="__main__":main()

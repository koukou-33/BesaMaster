"""One isolated deterministic tool invocation; parent enforces total time budget."""

import json
import sys
from pathlib import Path

from srs_agent.agent.contracts import Action, AskRequest
from srs_agent.agent.gate import verify_evidence
from srs_agent.agent.tools import execute_action, fingerprint
from srs_agent.data.workspace import Workspace


def main():
    job = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
    action_index = int(sys.argv[2])
    request = AskRequest.model_validate(job["request"])
    action = Action.model_validate(job["plan"]["actions"][action_index])
    workspace = Workspace(
        Path(job["workspace"]), artifact_key=job["job_id"] + ":" + fingerprint(request, action)
    )
    artifact_id = workspace.new_artifact_id()
    if (
        workspace._inside(f"artifacts/{artifact_id}.json").exists()
        or workspace._inside(f"artifacts/{artifact_id}/manifest.json").exists()
    ):
        result, _, _ = verify_evidence(
            workspace, request, action, artifact_id, job["input_snapshot"]
        )
    else:
        # A pre-publication crash may leave this job/action's temporary JSON only.
        workspace._inside(f"artifacts/{artifact_id}.pending").unlink(missing_ok=True)
        result = execute_action(workspace, request, action)
    output = Path(sys.argv[1]).parent / f"result-{action_index}.json"
    pending = output.with_suffix(".pending")
    pending.write_text(json.dumps(result, ensure_ascii=False, allow_nan=False), encoding="utf-8")
    pending.replace(output)


if __name__ == "__main__":
    main()

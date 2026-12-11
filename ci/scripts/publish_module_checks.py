#!/usr/bin/env python3
#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

"""Publish the actual reusable-workflow jobs as checks on the authorized PR head."""

import argparse
import json
import os
import subprocess
import time


def get_pages(endpoint, key):
    output = subprocess.check_output(["gh", "api", "--paginate", "--slurp", endpoint])
    return [item for page in json.loads(output) for item in page[key]]


def publish(job, check, repo, sha, external_id):
    status = job["status"]
    if status not in ("in_progress", "completed"):
        status = "queued"
    if check and (check["status"], check["conclusion"]) == (status, job["conclusion"]):
        return check

    url = job["html_url"]
    payload = {
        "name": f"/ci {job['name']}",
        "details_url": url,
        "status": status,
        "output": {"title": job["name"], "summary": f"[View job and logs]({url})"},
    }
    if status == "completed":
        payload.update(conclusion=job["conclusion"], completed_at=job["completed_at"])
    if status != "queued" and job["started_at"]:
        payload["started_at"] = job["started_at"]

    endpoint = f"repos/{repo}/check-runs"
    if check:
        method = "PATCH"
        endpoint += f"/{check['id']}"
    else:
        method = "POST"
        payload.update(head_sha=sha, external_id=external_id)
    output = subprocess.check_output(
        ["gh", "api", "--method", method, endpoint, "--input", "-"],
        input=json.dumps(payload).encode(),
    )
    return json.loads(output)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--watch", action="store_true")
    args = parser.parse_args()
    repo = os.environ["GITHUB_REPOSITORY"]
    run = os.environ["GITHUB_RUN_ID"]
    sha = os.environ["PR_HEAD_SHA"]
    module = os.environ["MODULE"]
    # The same commit can have multiple commands and reruns. A job ID identifies
    # one execution, even when two executions have identical matrix names.
    checks = {
        check["external_id"]: check
        for check in get_pages(
            f"repos/{repo}/commits/{sha}/check-runs?filter=all&per_page=100",
            "check_runs",
        )
        if (check.get("app") or {}).get("slug") == "github-actions"
        and (check["external_id"] or "").startswith(f"module-ci/{run}/")
    }

    while True:
        jobs = get_pages(
            f"repos/{repo}/actions/runs/{run}/jobs?filter=latest&per_page=100", "jobs"
        )
        module_jobs = [job for job in jobs if job["name"].startswith(f"{module} / ")]
        for job in module_jobs:
            external_id = f"module-ci/{run}/{job['id']}"
            checks[external_id] = publish(
                job, checks.get(external_id), repo, sha, external_id
            )

        if not args.watch or (
            module_jobs and all(job["status"] == "completed" for job in module_jobs)
        ):
            return
        # A cancelled reusable call can finish before its matrix expands.
        if any(job["name"] == module and job["status"] == "completed" for job in jobs):
            return
        time.sleep(30)


if __name__ == "__main__":
    main()

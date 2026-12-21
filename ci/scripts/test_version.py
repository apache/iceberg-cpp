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

"""Check the generated version header for Git checkouts and source archives."""

import shutil
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def run(*args, cwd):
    return subprocess.check_output(args, cwd=cwd, text=True).strip()


def check_version(source, version, commit, *, without_git=False):
    script = source / "check.cmake"
    script.write_text(
        "cmake_minimum_required(VERSION 3.25)\n"
        'set(PROJECT_SOURCE_DIR "${CMAKE_CURRENT_LIST_DIR}")\n'
        "set(PROJECT_VERSION 1.2.3)\n"
        'include("${PROJECT_SOURCE_DIR}/cmake_modules/IcebergBuildUtils.cmake")\n'
        'iceberg_configure_version_header("${PROJECT_SOURCE_DIR}/src/iceberg/version.h.in" '
        '"${PROJECT_SOURCE_DIR}/version.h")\n'
    )
    args = ["-DCMAKE_DISABLE_FIND_PACKAGE_Git=TRUE"] if without_git else []
    run("cmake", *args, "-P", str(script), cwd=source)
    header = (source / "version.h").read_text().splitlines()
    assert f'#define ICEBERG_VERSION_STRING "{version}"' in header, header
    assert f'#define ICEBERG_GIT_COMMIT_ID "{commit}"' in header, header


def main():
    with tempfile.TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        repo = tmp / "repo"
        repo.mkdir()
        for file in (
            ".gitattributes",
            ".git_archival.txt",
            "cmake_modules/IcebergBuildUtils.cmake",
            "src/iceberg/version.h.in",
        ):
            path = repo / file
            path.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(ROOT / file, path)
        run("git", "init", "-q", cwd=repo)
        run("git", "config", "user.name", "Version Test", cwd=repo)
        run("git", "config", "user.email", "test@example.com", cwd=repo)
        run("git", "config", "commit.gpgsign", "false", cwd=repo)
        run("git", "config", "tag.gpgsign", "false", cwd=repo)
        run("git", "config", "core.hooksPath", str(tmp / "no-hooks"), cwd=repo)
        run("git", "add", ".", cwd=repo)
        run("git", "commit", "-qm", "Initial commit", cwd=repo)
        commit = run("git", "rev-parse", "HEAD", cwd=repo)
        check_version(repo, "1.2.3-SNAPSHOT", commit)
        run("git", "tag", "v1.2.2", cwd=repo)
        check_version(repo, "1.2.3-SNAPSHOT", commit)

        def check_archive(name, version, expected_commit, source=repo):
            archive = tmp / f"{name}.tar"
            # Match the release workflow, which exports HEAD rather than a tree.
            run("git", "archive", "HEAD", "-o", str(archive), cwd=source)
            # Also ensure a source archive nested in a different Git checkout
            # does not read that checkout's commit or tag.
            target = repo / name
            target.mkdir()
            run("tar", "xf", str(archive), cwd=target)
            check_version(target, version, expected_commit, without_git=True)
            check_version(target, version, expected_commit)

        check_archive("wrong-version", "1.2.3-SNAPSHOT", commit)
        run("git", "tag", "v1.2.3-rc1-invalid", cwd=repo)
        check_version(repo, "1.2.3-SNAPSHOT", commit)
        run("git", "tag", "-d", "v1.2.3-rc1-invalid", cwd=repo)
        run("git", "tag", "-a", "v1.2.3-rc1", "-m", "RC1", cwd=repo)
        check_version(repo, "1.2.3", commit)
        check_archive("rc", "1.2.3", commit)
        shallow = tmp / "shallow"
        run(
            "git", "clone", "-q", "--depth=1", "--branch", "v1.2.3-rc1",
            repo.as_uri(), str(shallow), cwd=tmp,
        )
        check_version(shallow, "1.2.3", commit)
        check_archive("shallow-rc", "1.2.3", commit, shallow)
        run("git", "tag", "-a", "v1.2.3", "-m", "Release", cwd=repo)
        check_version(repo, "1.2.3", commit)
        check_archive("release", "1.2.3", commit)

        run("git", "commit", "--allow-empty", "-qm", "Next commit", cwd=repo)
        next_commit = run("git", "rev-parse", "HEAD", cwd=repo)
        check_version(repo, "1.2.3-SNAPSHOT", next_commit)
        check_archive("snapshot", "1.2.3-SNAPSHOT", next_commit)

        plain = tmp / "plain"
        shutil.copytree(repo, plain, ignore=shutil.ignore_patterns(".git"))
        check_version(plain, "1.2.3-SNAPSHOT", "unknown", without_git=True)


if __name__ == "__main__":
    main()

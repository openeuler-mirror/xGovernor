#!/usr/bin/env python3
"""Build an E2B root template from a SWE-bench testbed image."""

import argparse
import json

from e2b import Template

from xgovernor_tasks.swe_bench.environment import testbed_dependencies_command


def template_from_image(image: str):
    return (
        Template().from_image(image)
        .run_cmd("id user >/dev/null 2>&1 || useradd -m -s /bin/bash user", user="root")
        .run_cmd("chown -R user:user /testbed", user="root")
        .run_cmd(testbed_dependencies_command(), user="root")
        .set_workdir("/testbed")
        .set_user("user")
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--image", required=True, help="SWE-bench image containing /testbed")
    parser.add_argument("--name", required=True, help="Unique name for the new template")
    args = parser.parse_args()
    built = Template.build(
        template_from_image(args.image),
        args.name,
        cpu_count=2,
        memory_mb=2048,
        request_timeout=300,
    )
    print(json.dumps({"template_id": built.template_id, "build_id": built.build_id}))


if __name__ == "__main__":
    main()

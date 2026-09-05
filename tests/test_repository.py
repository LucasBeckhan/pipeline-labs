"""Cheap consistency checks that do not require Docker or an execution engine."""

from pathlib import Path
import re
import xml.etree.ElementTree as ET


ROOT = Path(__file__).resolve().parents[1]


def test_lab_01_to_15_guides_are_actionable_for_beginners():
    """Keep the course from regressing to command-only, context-free notes."""
    problems = []
    for number in range(1, 16):
        matches = sorted((ROOT / "labs").glob(f"{number:02d}-*/README.md"))
        if len(matches) != 1:
            problems.append(
                f"Lab {number:02d}: expected exactly one README, found {len(matches)}"
            )
            continue

        guide = matches[0]
        content = guide.read_text(encoding="utf-8")
        required_markers = (
            "学习目标",
            "【重点】",
            "【难点】",
            "预期",
            "分析",
            "面试",
            "验收",
        )
        missing = [marker for marker in required_markers if marker not in content]
        if missing:
            problems.append(
                f"{guide.relative_to(ROOT)}: missing {', '.join(missing)}"
            )

    assert not problems, "Incomplete beginner lab guides:\n" + "\n".join(problems)


def test_document_links_resolve():
    documents = [ROOT / "README.md"]
    documents.extend(sorted((ROOT / "docs").rglob("*.md")))
    documents.extend(sorted((ROOT / "labs").rglob("*.md")))
    missing = []
    for document in documents:
        for target in re.findall(r"\[[^\]\n]+\]\(([^)\s]+)\)", document.read_text(encoding="utf-8")):
            if target.startswith(("https:", "http:", "mailto:", "#")):
                continue
            path = target.split("#", 1)[0]
            if not (document.parent / path).exists():
                missing.append("{0}: {1}".format(document.relative_to(ROOT), target))
    assert not missing, "Broken local documentation links:\n" + "\n".join(missing)


def test_documented_make_targets_exist():
    """Catch tutorial commands that cannot be found in the real Makefile."""
    makefile = (ROOT / "Makefile").read_text(encoding="utf-8")
    targets = set(re.findall(r"^([a-zA-Z0-9_.-]+):", makefile, flags=re.MULTILINE))
    documents = [ROOT / "README.md"]
    documents.extend(sorted((ROOT / "docs").rglob("*.md")))
    documents.extend(sorted((ROOT / "labs").rglob("*.md")))

    unknown = []
    for document in documents:
        content = document.read_text(encoding="utf-8")
        for match in re.finditer(r"\bmake\s+(?:-n\s+)?([a-zA-Z0-9_.-]+)", content):
            target = match.group(1)
            # These are explanatory placeholders/prefixes, not commands.
            if (
                target == "target"
                or target.startswith("-")
                or target.endswith("-")
                or set(target) == {"."}
            ):
                continue
            if target not in targets:
                line = content.count("\n", 0, match.start()) + 1
                unknown.append(f"{document.relative_to(ROOT)}:{line}: make {target}")

    assert not unknown, "Unknown documented Make targets:\n" + "\n".join(unknown)


def test_engine_versions_match_runtime_pins():
    versions = dict(
        line.split("=", 1)
        for line in (ROOT / "versions.env").read_text().splitlines()
        if line and not line.startswith("#")
    )
    spark_requirements = (ROOT / "requirements/spark.txt").read_text()
    ray_requirements = (ROOT / "requirements/ray.txt").read_text()
    assert "pyspark[pipelines]==" + versions["SPARK_VERSION"] in spark_requirements
    assert "ray[data,default]==" + versions["RAY_VERSION"] in ray_requirements

    pom = ET.parse(ROOT / "labs/flink/pom.xml")
    namespaces = {"m": "http://maven.apache.org/POM/4.0.0"}
    dependencies = {
        dependency.findtext("m:artifactId", namespaces=namespaces):
            dependency.findtext("m:version", namespaces=namespaces)
        for dependency in pom.findall("m:dependencies/m:dependency", namespaces)
    }
    for artifact in ("flink-streaming-java", "flink-clients", "flink-connector-files"):
        assert dependencies[artifact] == versions["FLINK_VERSION"]
    flink_minor = ".".join(versions["FLINK_VERSION"].split(".")[:2])
    assert dependencies["flink-connector-kafka"].endswith("-" + flink_minor)


def test_kubernetes_examples_match_runtime_pins():
    versions = dict(
        line.split("=", 1)
        for line in (ROOT / "versions.env").read_text().splitlines()
        if line and not line.startswith("#")
    )
    manifests = ROOT / "labs/14-kubernetes/manifests"
    flink = (manifests / "flinkdeployment.yaml").read_text()
    ray_cluster = (manifests / "raycluster.yaml").read_text()
    ray_job = (manifests / "rayjob.yaml").read_text()

    assert "image: flink:" + versions["FLINK_VERSION"] + "-java17" in flink
    for ray_manifest in (ray_cluster, ray_job):
        assert 'rayVersion: "' + versions["RAY_VERSION"] + '"' in ray_manifest
        assert "image: rayproject/ray:" + versions["RAY_VERSION"] in ray_manifest

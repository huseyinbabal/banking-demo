import json
import subprocess
import sys
import unittest
from pathlib import Path

SCRIPTS = Path(__file__).parents[1]
sys.path.insert(0, str(SCRIPTS))

from affected_services import SERVICES, to_build, to_test  # noqa: E402

ALL = ["account", "fast-gateway", "fraud", "notification", "stock", "transfer"]


class AffectedServicesTest(unittest.TestCase):
    """SPEC 20.2'deki tablo."""

    def test_service_folder_runs_only_its_own_tests(self):
        for service in ALL:
            with self.subTest(service):
                self.assertEqual(to_test([f"{service}/src/main/java/A.java"]), [service])
                self.assertEqual(to_test([f"{service}/pom.xml"]), [service])
                self.assertEqual(to_build([f"{service}/pom.xml"]), [service])

    def test_several_services_run_once_each(self):
        files = ["transfer/pom.xml", "account/src/A.java", "transfer/src/B.java", "SPEC.md"]
        self.assertEqual(to_test(files), ["account", "transfer"])

    def test_shared_files_run_everything(self):
        for file in [
            "contracts/fraud.proto",
            "contracts/transfer.yaml",
            "contracts/consumers/mobile-client/transfer_create.yaml",
            "pom.xml",
            "mvnw",
            "mvnw.cmd",
            ".mvn/wrapper/maven-wrapper.properties",
            ".github/workflows/ci.yml",
        ]:
            with self.subTest(file):
                self.assertEqual(to_test([file]), ALL)
                self.assertEqual(to_build([file]), ALL)

    def test_image_files_build_every_image_without_testing(self):
        for file in ["Dockerfile", ".dockerignore", "compose.yaml"]:
            with self.subTest(file):
                self.assertEqual(to_test([file]), [])
                self.assertEqual(to_build([file, "fraud/pom.xml"]), ALL)

    def test_files_no_service_depends_on_run_nothing(self):
        for file in [
            "e2e-tests/src/test/java/A.java",
            "e2e-tests/pom.xml",
            "mobile-client/src/main/java/A.java",
            "mobile-client/pom.xml",
            "debezium/transfer-outbox.json",
            "SPEC.md",
            "account/README.md",
            "tasks/plan.md",
            "kafka-ui/config.yaml",
            "redocly.yaml",
            ".gitignore",
        ]:
            with self.subTest(file):
                self.assertEqual(to_test([file]), [])
                self.assertEqual(to_build([file]), [])

    def test_unknown_file_runs_everything(self):
        for file in ["loan/pom.xml", "yeni.txt", "accounting/A.java", "docs/Dockerfile"]:
            with self.subTest(file):
                self.assertEqual(to_test([file, "SPEC.md"]), ALL)
                self.assertEqual(to_build([file, "SPEC.md"]), ALL)

    def test_no_change_runs_nothing(self):
        self.assertEqual(to_test([]), [])
        self.assertEqual(to_build([]), [])

    def test_every_module_with_production_code_is_known(self):
        """Yeni servis listeye eklenmezse bu test düşer."""
        root = SCRIPTS.parents[1]
        modules = {path.parts[-3] for path in root.glob("*/src/main")}
        self.assertEqual(set(SERVICES), modules - {"mobile-client"})


class CommandLineTest(unittest.TestCase):
    """İş akışı, git'in NUL ile ayırdığı listeyi verir; çıktıyı iş çıktısı olarak kullanır."""

    def run_with(self, stdin, *arguments):
        return subprocess.run(
            [sys.executable, SCRIPTS / "affected_services.py", *arguments],
            input=stdin,
            capture_output=True,
            check=True,
        ).stdout.decode()

    def test_reads_names_as_git_writes_them(self):
        names = "fraud/src/boşluklu ad.java\0fraud/src/a\nb.java\0".encode()
        self.assertEqual(self.run_with(names), 'services=["fraud"]\nimages=["fraud"]\n')

    def test_services_and_images_can_differ(self):
        expected = f"services=[]\nimages={json.dumps(ALL)}\n"
        self.assertEqual(self.run_with(b"Dockerfile\0"), expected)

    def test_no_change_is_an_empty_list(self):
        self.assertEqual(self.run_with(b""), "services=[]\nimages=[]\n")

    def test_all_ignores_the_changes(self):
        expected = f"services={json.dumps(ALL)}\nimages={json.dumps(ALL)}\n"
        self.assertEqual(self.run_with(b"", "--all"), expected)


if __name__ == "__main__":
    unittest.main()

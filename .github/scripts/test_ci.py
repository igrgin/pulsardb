from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from check_links import broken_links
from ci import targets


class SelectionTests(unittest.TestCase):
    def test_docs_and_editor_metadata_skip_go(self):
        paths = ["README.md", "docs/guide.md", "docs/images/chart.png",
                 ".github/pull_request_template.md", ".idea/modules.xml"]
        self.assertEqual(targets(paths), [])

    def test_only_affected_integration_packages_once(self):
        paths = ["test/integration/raft/read_test.go", "test/integration/raft/recovery_test.go",
                 "test/integration/command/batching_test.go"]
        self.assertEqual(targets(paths), ["./test/integration/command", "./test/integration/raft"])

    def test_uncertain_shared_or_mixed_changes_run_everything(self):
        required = {"check", "./test/integration/command", "./test/integration/raft",
                    "./test/integration/transport"}
        for paths in (
            [], ["unrecognized"], ["go.mod"], ["Makefile"], [".github/workflows/ci.yml"],
            ["docs/example.go"], ["internal/static/application.yml"],
            ["test/integration/helper/test_cluster.go"], ["README.md", "cmd/main.go"],
            ["test/integration/raft/read_test.go", "internal/raft/storage.go"],
        ):
            with self.subTest(paths=paths):
                self.assertTrue(required.issubset(targets(paths)))

    def test_missing_local_link_fails_until_target_exists(self):
        with TemporaryDirectory() as directory:
            page = Path(directory) / "README.md"
            page.write_text("[Guide](guide.md#start)\n![Image](https://example.org/a.png)")
            self.assertEqual(len(list(broken_links(page))), 1)
            (page.parent / "guide.md").touch()
            self.assertEqual(list(broken_links(page)), [])

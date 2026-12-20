import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
import argo
import pipeline as p
import sample
import storage
from label import label
from consume import baseline


class Bucket(dict):
    def get_object(self, key):
        return io.BytesIO(self[key])

    def put_object(self, key, data, headers):
        if key in self:
            raise AssertionError("unexpected overwrite")
        self[key] = data


class Checks(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.src = Path(tmp.name) / "src"
        self.run_dir = Path(tmp.name) / "out"
        sample.generate(self.src)

    def test_release(self):
        run = self.run_dir
        m = p.local(self.src, run)
        self.assertEqual(m["rejected"], {"arm-4": "stale_state"})
        self.assertAlmostEqual(m["train_action_mean"][0], 0.26)
        self.assertEqual(baseline(run)["val"], 40)
        self.assertEqual(m, p.local(self.src, run))
        (run / "arm-0.parquet").write_bytes(b"bad")
        with self.assertRaises(ValueError):
            baseline(run)

    def test_split(self):
        path = self.src / "source.json"
        source = p.read(path)
        source["episodes"][1]["split"] = "val"
        path.write_bytes(p.encode(source))
        with self.assertRaisesRegex(ValueError, "leakage"):
            p.local(self.src, self.run_dir)

    def test_interrupted(self):
        run = self.run_dir
        p.plan(self.src, run)
        p.prepare(self.src, run, "arm-0")
        with self.assertRaises(FileNotFoundError):
            p.publish(run)
        (self.src / "arm-1.mcap").write_bytes(b"changed")
        with self.assertRaisesRegex(ValueError, "input changed"):
            p.prepare(self.src, run, "arm-1")
        self.assertFalse((run / "manifest.json").exists())

    def test_transport(self):
        bucket = Bucket()
        source = p.read(self.src / "source.json")
        for item in source["episodes"]:
            name = item["id"] + ".mcap"
            data = (self.src / name).read_bytes()
            item["sha256"] = p.digest(data)
            bucket["raw/" + name] = data
        bucket["raw/source.json"] = p.encode(source)
        cache = self.src.parent / "cache"
        storage.fetch(bucket, "raw", cache, p.digest(p.encode(source)))
        p.local(cache, self.run_dir)
        dest = storage.push(bucket, "datasets", self.run_dir)
        self.assertEqual(list(bucket)[-1], dest + "/manifest.json")
        self.assertNotIn(dest + "/arm-4.parquet", bucket)

    def test_no_blind_retry(self):
        p.local(self.src, self.run_dir)
        with (
            patch.dict("os.environ", DASHSCOPE_API_KEY="test"),
            patch("urllib.request.urlopen", side_effect=TimeoutError) as call,
        ):
            with self.assertRaises(TimeoutError):
                label(self.run_dir, "arm-0", "test", True)
            with self.assertRaises(FileExistsError):
                label(self.run_dir, "arm-0", "test", True)
            self.assertEqual(call.call_count, 1)

    def test_template(self):
        image = "registry.example/arm@sha256:" + "a" * 64
        template, wf = argo.render(image, "arm-data", "demo")
        self.assertEqual(
            wf["spec"]["workflowTemplateRef"]["name"], template["metadata"]["name"]
        )
        with self.assertRaises(ValueError):
            argo.render(image, "arm-data", "../etc")
        with self.assertRaises(ValueError):
            argo.render("repo:latest", "arm-data", "demo")

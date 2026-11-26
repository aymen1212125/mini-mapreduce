import json
import os
import tempfile
import unittest

from mapreduce import storage
from mapreduce.splitter import make_splits, read_split


class TempDirTest(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self._tmp.cleanup)
        self.dir = self._tmp.name

    def write(self, name, content):
        path = os.path.join(self.dir, name)
        with open(path, "wb") as f:
            f.write(content)
        return path


class SplitterTest(TempDirTest):
    def test_every_line_is_read_exactly_once_for_any_split_size(self):
        content = "alpha\n\nbeta gamma\r\néàü ✓\nlast line without newline".encode()
        path = self.write("in.txt", content)
        expected = ["alpha", "", "beta gamma", "éàü ✓", "last line without newline"]
        for size in range(1, len(content) + 2):
            lines = [line for s in make_splits([path], size) for _, line in read_split(s)]
            self.assertEqual(lines, expected, f"split_size={size}")

    def test_empty_file_has_no_split(self):
        self.assertEqual(make_splits([self.write("empty", b"")], 10), [])

    def test_missing_file(self):
        with self.assertRaises(FileNotFoundError):
            make_splits([os.path.join(self.dir, "nope")], 10)


class StorageTest(TempDirTest):
    def test_partition_is_stable(self):
        # Known CRC32 value: it must be the same in every interpreter.
        self.assertEqual(storage.partition_of("123456789", 2**32), 0xCBF43926)

    def test_string_fast_path_matches_json(self):
        for key in ["", "abc", 'quote " and \\', "a\nb\x00", "éàü ✓ 😀", "\u2028"]:
            self.assertEqual(storage.encode_key(key), json.dumps(key, ensure_ascii=False))

    def test_records_keep_special_characters(self):
        path = os.path.join(self.dir, "r")
        values = ["a\nb", "tab\there", " ", {"x": [1, 2]}]
        records = [(storage.encode_key(("k", i)), v) for i, v in enumerate(values)]
        storage.write_records(path, records)
        self.assertEqual(list(storage.read_records(path)), records)

    def test_multi_pass_merge(self):
        paths = []
        for i in range(10):
            path = os.path.join(self.dir, f"f{i}")
            keys = sorted(storage.encode_key(f"k{(i * j) % 13:02d}") for j in range(5))
            storage.write_records(path, [(k, 1) for k in keys])
            paths.append(path)
        merged = list(storage.merge_sorted_files(
            paths, os.path.join(self.dir, "scratch"), fan_in=3))
        self.assertEqual(len(merged), 50)
        self.assertEqual([k for k, _ in merged], sorted(k for k, _ in merged))
        self.assertEqual(sorted(os.listdir(self.dir)), sorted(f"f{i}" for i in range(10)))

    def test_atomic_write_leaves_nothing_on_failure(self):
        path = os.path.join(self.dir, "result")
        with self.assertRaises(RuntimeError):
            with storage.atomic_write(path) as f:
                f.write("half")
                raise RuntimeError("stop")
        self.assertEqual(os.listdir(self.dir), [])


if __name__ == "__main__":
    unittest.main()

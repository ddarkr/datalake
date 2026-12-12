"""활성 폴더와 사용자 데이터를 보존하는 Grafana 폴더 전환 검사."""
import copy
import unittest

from scripts.database.grafana_folders import FolderError, reconcile


def resource(uid, title, parent=""):
    return {"metadata": {"name": uid, "uid": uid + "-instance", "resourceVersion": "7",
                         "annotations": {"grafana.app/folder": parent, "user-note": "보존"}},
            "spec": {"title": title}}


class FolderMigration(unittest.TestCase):
    def test_existing_root_and_unrelated_folders_survive_repeated_migration(self):
        stored = {"legacy-root": resource("legacy-root", "Datalake"),
                  "personal": resource("personal", "개인 기록"),
                  "datalake-ai": resource("datalake-ai", "이전 제목"),
                  "datalake-drives": resource("datalake-drives", "주행", "personal")}
        personal = copy.deepcopy(stored["personal"])
        writes = []

        def request(method, path, body=None, missing_ok=False):
            if method == "GET" and "?" in path:
                # 기존 root가 두 번째 페이지에 있어도 새 root를 만들면 안 됩니다.
                if "continue=next" in path:
                    return {"items": [copy.deepcopy(stored["legacy-root"])]}
                return {"items": [copy.deepcopy(stored["personal"])],
                        "metadata": {"continue": "next"}}
            uid = path.rsplit("/", 1)[1] if method != "POST" else body["metadata"]["name"]
            if method == "GET":
                return copy.deepcopy(stored.get(uid))
            writes.append((method, uid))
            if method == "PUT":
                self.assertEqual(body["metadata"]["resourceVersion"], "7")
            stored[uid] = copy.deepcopy(body)
            return copy.deepcopy(body)

        self.assertEqual(reconcile(request), "legacy-root")
        self.assertEqual(stored["personal"], personal)
        self.assertEqual(stored["datalake-ai"]["metadata"]["annotations"]["user-note"], "보존")
        self.assertEqual(stored["datalake-drives"]["metadata"]["annotations"]["grafana.app/folder"],
                         "personal")
        self.assertEqual(stored["datalake-ai"]["metadata"]["annotations"]["grafana.app/folder"],
                         "legacy-root")
        self.assertNotIn("datalake-root", stored)
        writes.clear()
        self.assertEqual(reconcile(request), "legacy-root")
        self.assertEqual(writes, [])

    def test_retired_empty_folders_are_removed_without_deleting_user_content(self):
        stored = {
            "root": resource("root", "Datalake"),
            "datalake-ai": resource("datalake-ai", "AI", "root"),
            "datalake-operations": resource("datalake-operations", "운영", "root"),
            "datalake-vehicle": resource("datalake-vehicle", "차량", "root"),
            "datalake-drives": resource("datalake-drives", "주행", "datalake-vehicle"),
            "datalake-charging": resource("datalake-charging", "충전"),
            "datalake-can": resource("datalake-can", "개인 폴더"),
            "datalake-home": resource("datalake-home", "홈", "root"),
            "datalake-battery": resource("datalake-battery", "배터리"),
        }
        counts = {"datalake-home": [{"resource": "dashboards", "count": 1}],
                  "datalake-battery": None}
        deletes = []

        def request(method, path, body=None, missing_ok=False):
            if method == "GET" and "?" in path:
                return {"items": list(copy.deepcopy(stored).values())}
            if method == "GET" and path.endswith("/counts"):
                uid = path.split("/")[-2]
                if uid in counts:
                    return {"counts": counts[uid]}
                children = sum(item["metadata"]["annotations"]["grafana.app/folder"] == uid
                               for item in stored.values())
                return {"counts": [{"resource": "folders", "count": children}]}
            uid = path.rsplit("/", 1)[1]
            if method == "GET":
                return copy.deepcopy(stored.get(uid))
            self.assertEqual(method, "DELETE")
            self.assertTrue(missing_ok)
            self.assertEqual(body, {"preconditions": {"uid": uid + "-instance", "resourceVersion": "7"}})
            deletes.append(uid)
            del stored[uid]

        self.assertEqual(reconcile(request), "root")
        self.assertEqual(deletes, ["datalake-drives", "datalake-charging", "datalake-vehicle"])
        self.assertEqual(set(stored), {"root", "datalake-ai", "datalake-operations", "datalake-can",
                                       "datalake-home", "datalake-battery"})
        deletes.clear()
        self.assertEqual(reconcile(request), "root")
        self.assertEqual(deletes, [])

    def test_ambiguous_root_fails_without_changing_folders(self):
        def request(method, path, body=None, missing_ok=False):
            self.assertEqual(method, "GET")
            return {"items": [resource("one", "Datalake"), resource("two", "Datalake")]}

        with self.assertRaises(FolderError):
            reconcile(request)


if __name__ == "__main__":
    unittest.main()

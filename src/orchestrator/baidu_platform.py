"""百度账号、整批回执和人工结案时的引用核对。"""
from collections import Counter
import json
import re
from urllib.parse import urlencode

from .upload_platform import BridgeError, identifier, protocol


TERMINAL = {"SUCCEEDED", "FAILED", "UNCERTAIN", "CANCELLED", "EXPIRED", "BLOCKED"}
RUNNING = {"WAITING_DEPENDENCY", "QUEUED", "CLAIMED", "VALIDATING", "RUNNING", "RETRY_WAIT", "RECOVERY_PENDING"}


def items(data, name="items"):
    rows = data.get(name)
    if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
        raise protocol()
    return rows


async def accounts(core, deployment, *, automatic=False):
    platforms = await core.bound_request(deployment, "/platforms", baidu=True)
    choices = [p for p in items(platforms) if p.get("id") == "baidu"]
    if len(choices) != 1:
        raise BridgeError("baidu_unavailable", "当前部署没有可核对的百度网盘平台", 503)
    platform = choices[0]
    capabilities = platform.get("capabilities")
    isolated = platform.get("enabled") is False and platform.get("reason") == "engine_unavailable"
    ready = platform.get("enabled") is True and not platform.get("reason")
    if (platform.get("configured") is not True or not isinstance(capabilities, dict)
            or not all(capabilities.get(k) is True for k in ("file_set", "conflict_fail"))
            or not (ready or (automatic and isolated))):
        raise BridgeError("baidu_unavailable", "百度引擎暂不可用或缺少文件集、同名拒绝能力", 503)
    data = await core.bound_request(deployment, "/accounts?view=summary", baidu=True)
    rows = [a for a in items(data) if a.get("platform") == "baidu"]
    names = Counter(name for a in rows for name in
                    {value for value in (a.get("id"), a.get("reference")) if isinstance(value, str)})
    result = []
    for row in rows:
        uid, account_id = row.get("remote_user_id"), row.get("id")
        if (not isinstance(uid, str) or not re.fullmatch("[1-9][0-9]*", uid)
                or not isinstance(account_id, str) or not account_id or names[account_id] != 1
                or not isinstance(row.get("display_name"), str) or row.get("enabled") is not True):
            continue
        reasons = row.get("block_reasons")
        if not isinstance(reasons, list) or any(not isinstance(r, str) for r in reasons):
            continue
        available = row.get("availability") == "ready" and not reasons
        temporary = (row.get("availability") == "blocked" and bool(reasons)
                     and set(reasons) <= {"maintenance", "credential_unverified"})
        if not available and not automatic:
            continue
        account = {k: row[k] for k in ("id", "remote_user_id", "display_name")}
        if automatic:
            account["invalid"] = "credential_invalid" in reasons
            account["allowed"] = available or temporary
            account["queued"] = isolated or temporary
        else:
            prefs = row.get("preferences")
            default = prefs.get("default_remote_directory") if isinstance(prefs, dict) else None
            account["default_directory"] = default if isinstance(default, str) else None
        result.append(account)
    return result


async def check_account(core, deployment, expected, *, automatic):
    choices = await accounts(core, deployment, automatic=automatic)
    for row in choices:
        if (row["id"], row["remote_user_id"]) == (expected["id"], expected["remote_user_id"]):
            if row.get("invalid"):
                raise BridgeError("credential_invalid", "百度凭据失效，请用原 UID 重新扫码，恢复后自动继续", 503)
            if not row.get("allowed", True):
                raise BridgeError("account_blocked", "百度账号被阻塞，暂不交单", 503)
            return row
    raise BridgeError("invalid_account", "百度账号不可用、身份不符或引用有歧义，请核对原账号")


def _ids(data, name):
    values = data.get(name)
    if not isinstance(values, list) or len({identifier(v) for v in values}) != len(values):
        raise protocol()
    return set(values)


def receipt(data, row, proof):
    if (data.get("status") != "accepted" or data.get("work_id") != row["work_id"]
            or data.get("config_version") != proof["yaml_version"]):
        raise protocol()
    identifier(data.get("batch_id"))
    for group, expected in (("task_ids", proof["file_count"]),
                            ("directory_operation_ids", len(proof["directories"]))):
        all_ids = _ids(data, group)
        owned, referenced = _ids(data, "owned_" + group), _ids(data, "referenced_" + group)
        if len(all_ids) != expected or owned & referenced or owned | referenced != all_ids:
            raise protocol()
    if set(data["task_ids"]) & set(data["directory_operation_ids"]):
        raise protocol()
    return data


def result(data, accepted, directories):
    if any(data.get(k) != accepted[k] for k in ("work_id", "batch_id")):
        raise protocol()
    counts, issues = Counter(), []
    for group, field, state in (("tasks", "task_id", "posting"),
                                ("directory_operations", "directory_operation_id", "status")):
        rows = items(data, group)
        ids = [identifier(item.get(field)) for item in rows]
        if len(ids) != len(set(ids)) or set(ids) != set(accepted[field + "s"]):
            raise protocol()
        if group == "directory_operations" and (len(rows) != len(set(directories))
                or any(not isinstance(item.get("remote_path"), str) for item in rows)
                or {item["remote_path"] for item in rows} != set(directories)):
            raise protocol()
        for item in rows:
            status = item.get(state)
            if not isinstance(status, str) or status not in TERMINAL | RUNNING:
                raise protocol()
            counts[status] += 1
            if status in TERMINAL and status != "SUCCEEDED":
                issues.append(dict(id=item[field], status=status))
    return dict(counts=dict(counts), issues=issues, terminal=set(counts) <= TERMINAL)


async def no_active_references(core, row):
    """仅人工结案及其实际清理时使用。聚合状态可能掩盖 UNCERTAIN 之外的在途项。"""
    cursor = None
    cursors = set()
    found = False
    while True:
        query = dict(work_id=row["work_id"], limit=100)
        if cursor:
            query["cursor"] = cursor
        page = await core.bound_request(row["deployment"], "/batches?" + urlencode(query), baidu=True)
        for batch in items(page):
            counts = batch.get("counts")
            if (batch.get("work_id") != row["work_id"] or not isinstance(counts, dict) or not counts
                    or not set(counts) <= TERMINAL or any(type(n) is not int or n < 0 for n in counts.values())
                    or any(type(batch.get(k)) is not int or batch[k] < 0 for k in ("task_count", "directory_count"))
                    or sum(counts.values()) != batch["task_count"] + batch["directory_count"]):
                raise BridgeError("in_use", "仍有执行引用或批次计数不全，保留快照")
            if identifier(batch.get("id")) == row["batch_id"]:
                if found:
                    raise protocol()
                original = json.loads(row["receipt"])
                if (batch["task_count"] != len(original["task_ids"])
                        or batch["directory_count"] != len(original["directory_operation_ids"])):
                    raise protocol()
                found = True
        if "next_cursor" not in page:
            raise protocol()
        after = page["next_cursor"]
        if after is None:
            break
        if not isinstance(after, str) or not after or after in cursors or not page["items"]:
            raise protocol()
        cursors.add(after)
        cursor = after
    if not found:
        raise BridgeError("batch_missing", "未查到原批次，保留快照")

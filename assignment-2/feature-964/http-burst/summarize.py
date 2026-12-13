"""Validate the fixed 12-cell matrix; publish original structured evidence, never stdout."""
import argparse
import hashlib
import json
import re
import statistics
from pathlib import Path

VERSIONS = {
    'baseline': '98bda8b366dcb99a4c3b11445e6615674d2ded0d',
    'candidate': 'fd72ba7b81897e521529a3b7c4fd7555fc892d89',
}
FAULTS = ('terminate', 'heartbeat-sql')
STAGES = ('normal', 'degraded', 'after_fault')
SECRET = re.compile(r'(?:postgres(?:ql)?(?:\+psycopg)?|redis)://[^\s/@]+:[^\s/@]+@|Authorization:\s*Bearer\s+\S+|(?:ghp_|github_pat_)[A-Za-z0-9_]{12,}', re.I)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def safe_bytes(path):
    data = path.read_bytes()
    require(not SECRET.search(data.decode('utf-8')), f'credential pattern in {path.name}')
    return data


def sha(data):
    return hashlib.sha256(data).hexdigest()


def collect(source, destination, tag):
    rows, expected_fixtures = [], None
    for repeat in range(1, 4):
        for label, commit in VERSIONS.items():
            for fault in FAULTS:
                key = f'round-{repeat}/{label}-{fault}'
                folder = source / key
                content = safe_bytes(folder / 'result.json')
                data = json.loads(content)
                require(data['source_git_head'] == commit and data['label'] == label and data['fault'] == fault, key)
                require(data['runs_per_stage'] == 4 and data['client_http_concurrency'] == 2 and data['consumer_slots'] == 2, key)
                fixture = dict(data['fixture_sha256'])
                # The reporting-only script was written during the native batch and is never imported by the probe.
                fixture.pop('summarize.py', None)
                expected_fixtures = expected_fixtures or fixture
                require(expected_fixtures == fixture, f'{key}: mismatched execution fixture SHA')
                outcome = data['outcome']
                rc = int((source / 'private' / f'round-{repeat}-{label}-{fault}.exit').read_text())
                require(rc in (0, 1, 2) and ((rc == 0) == (outcome == 'passed')), f'{key}: invalid outcome/exit')
                stages = data['stages']
                counts = {}
                for stage in STAGES:
                    tasks = stages[stage]['tasks']
                    require(len(tasks) == 4, f'{key}: missing planned slots')
                    counts[stage] = {
                        'planned': 4,
                        'called': sum(row.get('submit_status') is not None for row in tasks),
                        'accepted': sum(row.get('submit_status') == 202 for row in tasks),
                        'read_back': sum(row.get('outcome') == 'completed_readback' for row in tasks),
                        'rejected_503_not_committed': sum(row.get('submit_status') == 503 and row.get('committed') is False for row in tasks),
                        'peak_slots': stages[stage].get('peak_distinct_slots'),
                    }
                events = data['timeline']
                release = next((e['elapsed_ms'] for e in events if e['event'] == 'blocker_released'), None)
                ready = next((e['elapsed_ms'] for e in events if e['event'] == 'http' and e.get('phase') == 'recover' and e.get('path') == '/readyz' and e.get('status') == 200), None)
                sample = {
                    'batch': tag, 'round': repeat, 'label': label, 'fault': fault,
                    'exit': rc, 'outcome': outcome, 'stages': counts,
                    'recovery_ms': None if release is None or ready is None else round(ready-release, 3),
                    'source_git_head': commit,
                    'result_sha256': sha(content),
                    'evidence': f'evidence/{tag}/{key}/result.json',
                }
                event = next((e for e in events if e['event'] == 'fixture_or_assertion_error'), None)
                if event:
                    sample['error'] = {k: event[k] for k in ('error_type', 'frames')}
                target = destination / tag / key
                target.mkdir(parents=True)
                (target / 'result.json').write_bytes(content)
                (target / 'redacted.jsonl').write_bytes(safe_bytes(folder / 'redacted.jsonl'))
                (target / 'exit.txt').write_text(f'{rc}\n', encoding='ascii')
                rows.append(sample)
    return rows, expected_fixtures


def write_report(out, rows, pilot):
    lines = ['# 第 23 课 · 多轮小并发 HTTP 对照', '',
             '固定比较 `98bda8b` → `fd72ba7`，每种版本 × 故障各 3 轮，每轮创建独立 PG/Redis 与 Agent。每阶段 4 个合成任务，以两波 × 2 并发提交；两个 consumer slots，同租户活跃上限 2。生成模型与授权为替身，保留真实 HTTP、租约、PostgreSQL/Redis、消息读回。', '',
             '## 正式矩阵', '',
             '所有 12 格均入表。退出 0＝夹具断言通过；2＝观察到降级且窗口内未恢复；1＝夹具/断言异常，保留其中已观测数据，整格不纳入有效对照汇总。恢复时延仅统计有效格中解除阻断到 `/readyz` 200，失败或未确认不估算为 7 秒。任务成功要求同一 Run 完成并读回；分母包括恢复失败而无法接单的计划样本。', '',
             '| 版本 / 故障 | 有效轮 / 计划 | 正常读回 / 计划 | 退化期 503 且未持久化 / 计划 | 恢复后读回 / 计划（按 202） | 降级后恢复轮数 | 成功恢复中位数（ms） |',
             '| --- | ---: | ---: | ---: | ---: | ---: | ---: |']
    for label in VERSIONS:
        for fault in FAULTS:
            valid = [r for r in rows if r['label'] == label and r['fault'] == fault and r['exit'] in (0, 2)]
            den = len(valid)*4
            def total(stage, key):
                return sum(r['stages'][stage][key] for r in valid)
            recovered = [r['recovery_ms'] for r in valid if r['exit'] == 0 and r['recovery_ms'] is not None]
            median = f'{statistics.median(recovered):.3f}' if recovered else '—'
            lines.append(f"| {label} / {fault} | {len(valid)}/3 | {total('normal','read_back')}/{den} | {total('degraded','rejected_503_not_committed')}/{den} | {total('after_fault','read_back')}/{den}（202: {total('after_fault','accepted')}） | {len(recovered)}/{len(valid)} | {median} |")
    lines += ['', '## 全部样本与执行诊断', '', '| 批次 / 轮 | 版本 / 故障 | 退出 | 正常 / 退化拒绝 / 恢复读回（每阶段 4） | 恢复 ms |', '| --- | --- | ---: | --- | ---: |']
    for row in rows + pilot:
        s = row['stages']
        lines.append(f"| [{row['batch']}/{row['round']}]({row['evidence']}) | {row['label']} / {row['fault']} | {row['exit']} ({row['outcome']}) | {s['normal']['read_back']} / {s['degraded']['rejected_503_not_committed']} / {s['after_fault']['read_back']} | {row['recovery_ms'] if row['recovery_ms'] is not None else '—'} |")
    lines += ['', '试跑与正式矩阵各自使用同批相同夹具，原始文件和退出码均保留；首批 `candidate/terminate` 第 1 轮在 Windows 挂载盘并发读取账本时发生 OSError，正式批统一将私有账本移到 WSL 原生临时目录，因此不混合两批作结论。公开附件仅为白名单结构化结果及脱敏时间线；未发布 stdout、请求头或原始应用日志。', '',
              '本实验仅覆盖小并发合成任务和两类 owner 故障，不评估真实模型质量、线上吞吐或生产 SLA。参考 [候选代码评审和门禁](https://github.com/gonggang1983/compassLocal/tree/assignment-2-feature-964-lesson23/assignment-2/feature-964/lesson23-verification)。', '']
    (out / 'BURST_REPORT.md').write_text('\n'.join(lines), encoding='utf-8')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('formal', type=Path)
    parser.add_argument('pilot', type=Path)
    parser.add_argument('out', type=Path)
    args = parser.parse_args()
    args.out.mkdir(parents=True)
    formal, formal_fixtures = collect(args.formal, args.out/'evidence', 'formal')
    pilot, pilot_fixtures = collect(args.pilot, args.out/'evidence', 'pilot')
    (args.out/'aggregate.json').write_text(json.dumps({'formal': formal, 'pilot': pilot, 'formal_fixtures': formal_fixtures, 'pilot_fixtures': pilot_fixtures}, ensure_ascii=False, indent=2)+'\n', encoding='utf-8')
    write_report(args.out, formal, pilot)
    print('Validated 12 formal + 12 pilot cells; all raw structured samples retained.')


if __name__ == '__main__':
    main()

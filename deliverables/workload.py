"""Build one finite, labelled, non-resampled 50/50 diagnostic sequence.

Labels describe semantic task classes, not observed cache decisions. Distinct
numeric facts deliberately require different answers even if an embedding model
finds two arithmetic questions similar. Cache decisions must be audited later.
"""
from collections import Counter
import hashlib
import json
from pathlib import Path
import re
import unicodedata


ROOT = Path(__file__).resolve().parent
SOURCE = Path(r'E:\竞赛\cl10-20261102-7e42\main\inputs\c020\source-trace.jsonl')
SOURCE_SHA256 = 'fbf15681c383b570bc90cce55a67d09cd624265112d55ee7be4ed1e311c70df5'
MODEL = 'DeepSeek33BV3'
PAIRS = 32768

PREFIXES = (
    '想确认一下，', '请说明，', '我想了解，', '麻烦解释一下，',
    '请帮我确认，', '这里有个配置问题：', '我想核对一个细节：', '请介绍一下，',
)
CONTEXTS = (
    '按当前这套服务的配置，', '就这套服务的设置而言，',
    '针对这里正在使用的设置，', '说到目前的配置，',
    '关于这套系统的配置值，', '对于这项服务的设置，',
    '围绕当前使用的参数，', '按这里所采用的参数，',
)
SUFFIXES = (
    '', '请直接给出这个配置值。', '请用一句话回答。', '请说明对应的数值。',
    '只需回答这一项。', '请围绕这个问题作答。', '请给出简短说明。', '我只需要了解这一配置。',
)
MAINS = {
    'S1': (
        '跨副本共享缓存中的条目默认能保留多久？',
        '第二层共享缓存的默认过期时长是多少？',
        '共享缓存层的默认条目有效期是多少？',
        '副本之间共享的缓存记录默认会在多长时间后失效？',
        '跨实例共享缓存里的数据默认多久到期？',
        '二级共享缓存中缓存项的默认存活时间是多少？',
        '第二级共享缓存的键值记录默认有效多久？',
        '共享的第二层缓存采用多长的默认失效窗口？',
        '跨副本复用的缓存项默认存活时长是多少？',
        '第二层缓存中共享记录的默认有效时长是多少？',
        '副本共同使用的缓存条目默认什么时候过期？',
        '跨副本那层共享缓存默认给条目设置多长有效期？',
        '共享缓存层对条目的默认保留时长是多少？',
        '二级共享缓存给缓存记录设置的默认有效期有多长？',
        '跨实例共享的缓存项在默认情况下能有效多长时间？',
        '跨副本共享缓存的条目默认过期时间间隔是多少？',
    ),
    'S2': (
        '存放嵌入向量的集合把向量维度设成了多少？',
        '嵌入向量集合里每条向量有多少个维度？',
        '用于保存嵌入的向量集合配置了多少维？',
        '集合中每条嵌入向量的维数是多少？',
        '写入向量集合的嵌入包含多少个坐标分量？',
        '存储嵌入的集合要求向量长度是多少维？',
        '嵌入存储集合采用的向量维度数是多少？',
        '集合里嵌入向量的坐标个数配置为多少？',
        '嵌入向量在该集合中被配置成多少维度？',
        '向量集合对每条嵌入规定的维数是多少？',
        '用于语义检索的嵌入集合存放多少维的向量？',
        '保存嵌入向量的集合采用多大的向量维数？',
        '集合中一个嵌入向量对应多少个坐标值？',
        '这里的嵌入集合把向量长度配置为几维？',
        '存储在集合里的嵌入向量由多少维构成？',
        '嵌入集合配置项中的向量维度具体是多少？',
    ),
    'S3': (
        '调用重排接口时一批最多能提交多少条候选？',
        '重排器单次请求允许的候选数量上限是多少？',
        '一次重排调用最多能够带上多少个候选条目？',
        '重排接口一批处理的候选数量最多是多少？',
        '向重排服务提交候选时单批最多有多少条？',
        '一次调用重排服务允许放入多少个候选作为上限？',
        '重排接口对单次候选条数规定的最大值是多少？',
        '重排器的一次打分请求最多包含多少条候选？',
        '发送给重排接口的一批候选最多能有几条？',
        '单批重排候选的条目数最大允许是多少？',
        '重排调用中候选列表的长度上限是多少？',
        '一次重排请求所接收的候选条目最多有多少？',
        '重排服务单次可接收的候选数最大是多少？',
        '重排接口每次打分允许提交的候选上限是多少？',
        '重排器一批打分时最多会接收多少个候选？',
        '调用重排接口所带候选列表最多可以包含几项？',
    ),
    'S4': (
        '进程内一级缓存最多能够保留多少个条目？',
        '本地一级缓存允许保存的最大条目数是多少？',
        '进程里的L1缓存最多能放多少条记录？',
        '一级内存缓存的条目数量上限是多少？',
        '进程内本地缓存最多容纳多少个缓存项？',
        '一级缓存允许留在内存中的记录最多有多少条？',
        '进程本地的一级缓存配置了多大的条目数上限？',
        'L1内存缓存最多允许存放多少个键值条目？',
        '进程内那层本地缓存的最大记录数是多少？',
        '一级本地缓存能够保留的缓存项上限是多少？',
        '本进程内一级缓存最多可以容纳几条数据记录？',
        'L1缓存的最大条目容量设置成了多少？',
        '一级内存缓存可存储的条目最多有几项？',
        '进程内一级缓存限制的最大键数量是多少？',
        '本地L1缓存中允许保留的记录数最大是多少？',
        '进程内存中的一级缓存条目容量上限具体是多少？',
    ),
}


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def normalize(text):
    return re.sub(r'\s+', '', unicodedata.normalize('NFKC', text)).casefold()


def repeat_prompt(index):
    intent = f'S{index % 4 + 1}'
    variant = index // 4
    suffix = variant % 8
    variant //= 8
    main = variant % 16
    variant //= 16
    context = variant % 8
    prefix = variant // 8
    assert 0 <= prefix < 8
    return intent, PREFIXES[prefix] + CONTEXTS[context] + MAINS[intent][main] + SUFFIXES[suffix]


def novel_prompt(index):
    operation = index % 4
    if operation == 0:
        a, b = 1000000000 + index * 1009, 700000000 + index * 37
        prompt, answer, name = f'请计算整数{a}与{b}的和，只返回精确整数结果。', a + b, 'addition'
    elif operation == 1:
        a, b = 5000000000 + index * 2017, 1000000000 + index * 73
        prompt, answer, name = f'请计算整数{a}减去{b}的差，只返回精确整数结果。', a - b, 'subtraction'
    elif operation == 2:
        a, b = 2000000 + index, 10000 + 2 * index
        prompt, answer, name = f'请计算整数{a}与{b}的乘积，只返回精确整数结果。', a * b, 'multiplication'
    else:
        b, answer = 10007 + index * 2, 9000000 + index
        a = b * answer
        prompt, name = f'请计算整数{a}除以{b}的商，这次除法能够整除，只返回精确整数结果。', 'division'
    return prompt, {'operation': name, 'operands': [a, b], 'expected_integer_answer': str(answer)}


def main():
    assert digest(SOURCE) == SOURCE_SHA256, 'prime-source drift'
    sources = [json.loads(line) for line in SOURCE.read_text(encoding='utf-8').splitlines() if line.strip()]
    assert {row['intent_id'] for row in sources} == set(MAINS)
    assert len(PREFIXES) * len(CONTEXTS) * 16 * len(SUFFIXES) == PAIRS // 4
    prime_normalized = {normalize(row['prompt']) for row in sources}
    seen, answer_seen = set(), set()
    cohorts, intents, operations = Counter(), Counter(), Counter()
    canonical = hashlib.sha256()
    with (ROOT / 'requests.jsonl').open('x', encoding='utf-8', newline='\n') as requests, (ROOT / 'labels.jsonl').open('x', encoding='utf-8', newline='\n') as labels:
        for index in range(PAIRS):
            novel, facts = novel_prompt(index)
            intent, repeat = repeat_prompt(index)
            assert facts['expected_integer_answer'] not in answer_seen
            answer_seen.add(facts['expected_integer_answer'])
            for cohort, prompt, intent_id, extra in (
                ('NEW', novel, f'NEW-{facts["operation"]}-{index:05d}', facts),
                ('REPEAT', repeat, intent, {'prime_intent_id': intent}),
            ):
                request_id = f'{cohort}-{index:05d}'
                normalized = normalize(prompt)
                assert normalized not in seen, ('duplicate', request_id)
                assert normalized not in prime_normalized, ('exact prime', request_id)
                seen.add(normalized)
                cohorts[cohort] += 1
                intents[intent_id if cohort == 'REPEAT' else 'NEW'] += 1
                if cohort == 'NEW':
                    operations[extra['operation']] += 1
                payload = {'model': MODEL, 'messages': [{'role': 'user', 'content': prompt}],
                           'temperature': 0, 'max_tokens': 512, 'stream': True}
                request = {'session_id': request_id, 'payload': payload}
                label = {'sequence_index': 2 * index + (cohort == 'REPEAT'), 'pair_index': index,
                         'session_id': request_id, 'cohort': cohort, 'intent_id': intent_id,
                         'prompt': prompt, 'prompt_sha256': hashlib.sha256(prompt.encode()).hexdigest(),
                         'semantic_expectation': 'unseen numeric facts requiring a distinct answer' if cohort == 'NEW' else 'same configuration fact as the labelled prime, different literal phrasing',
                         **extra}
                request_line = json.dumps(request, ensure_ascii=False, separators=(',', ':'))
                requests.write(request_line + '\n')
                labels.write(json.dumps(label, ensure_ascii=False, separators=(',', ':')) + '\n')
                canonical.update((request_line + '\n').encode())
    audit = {
        'schema': 'strict_labelled_5050_workload_v1', 'planned_request_count': PAIRS * 2,
        'planned_cohort_counts': dict(cohorts), 'repeat_intent_counts': {k: intents[k] for k in MAINS},
        'novel_operation_counts': dict(operations), 'unique_normalized_prompts': len(seen),
        'normalized_duplicate_count': 0, 'exact_prime_overlap': 0,
        'unique_new_expected_answers': len(answer_seen), 'order': 'NEW then REPEAT, one pair at a time; no shuffle or resampling',
        'requests_schema': 'AIPerf mooncake_trace, one unique session_id per line, verbatim payload, no timestamp',
        'source': {'path': str(SOURCE), 'sha256': SOURCE_SHA256},
        'files': {name: {'path': str(ROOT / name), 'sha256': digest(ROOT / name)} for name in ('requests.jsonl', 'labels.jsonl', 'workload.py')},
        'canonical_request_lines_sha256': canonical.hexdigest(),
        'limitations': [
            '50/50 is the frozen semantic cohort composition, not an observed 50% MISS/50% L3 HIT claim.',
            'NEW numeric facts and expected answers are distinct; an embedding model may still confuse them. Actual reuse must be checked per request.',
            'REPEAT sentences are explicit finite natural wording combinations for four seeded facts; no random nonce or UUID is inserted into prompt text.',
            'The upstream is Mock; arithmetic answer metadata does not assert that the Mock responses are correct.',
        ],
    }
    (ROOT / 'workload-audit.json').write_text(json.dumps(audit, ensure_ascii=False, indent=2) + '\n', encoding='utf-8')
    print(json.dumps({key: audit[key] for key in ('planned_request_count', 'planned_cohort_counts', 'repeat_intent_counts', 'unique_normalized_prompts', 'normalized_duplicate_count', 'exact_prime_overlap')}, ensure_ascii=False))


if __name__ == '__main__':
    main()

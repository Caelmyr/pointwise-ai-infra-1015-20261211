from dataclasses import asdict, dataclass, field
from hashlib import sha256
from json import dumps

from ..pagebook.contracts import TensorLayout, checked_id

POLICY_TAIL_FIRST = 'tail-first'
POLICY_PARALLEL = 'parallel'
BATCH_POLICIES = (POLICY_TAIL_FIRST, POLICY_PARALLEL)
MAX_BATCH_REQUESTS = 64


@dataclass(frozen=True)
class Request:
    job: str
    export: str
    stream: int
    layout: TensorLayout
    minimum: int = 1

    def __post_init__(self):
        checked_id(self.job)
        checked_id(self.export)
        if not 1 <= self.stream <= 255 or not 1 <= self.minimum <= 16384:
            raise ValueError('invalid request stream or page minimum')


@dataclass(frozen=True)
class RestorePlan:
    job: str
    export: str
    stream: int
    generation: int
    length: int
    proof: str
    model: str
    revision: str
    byte_width: int
    source_start: int
    source_stop: int

    @classmethod
    def from_prefix(cls, request, chosen):
        layout = chosen.layout
        return cls(request.job, chosen.export, chosen.stream, chosen.generation, chosen.pages,
                   chosen.digest, layout.model, layout.revision, layout.page_bytes, chosen.start, chosen.stop)

    def identity(self):
        return [self.export, self.stream, self.generation, self.length,
                self.proof, self.model, self.revision, self.byte_width]


@dataclass(frozen=True)
class BatchItem:
    job: str
    export: str
    stream: int
    layout: TensorLayout
    minimum: int = 1
    position: int | None = None

    def __post_init__(self):
        checked_id(self.job)
        checked_id(self.export)
        if not 1 <= self.stream <= 255:
            raise ValueError('invalid request stream')
        if not 1 <= self.minimum <= 16384:
            raise ValueError('invalid page minimum')
        if self.position is not None and not 1 <= self.position <= 16384:
            raise ValueError('invalid requested seal position')

    @classmethod
    def from_dict(cls, raw):
        if not isinstance(raw, dict):
            raise ValueError('batch request item must be an object')
        try:
            layout = TensorLayout(**raw['layout'])
        except KeyError as exc:
            raise ValueError(f'batch item missing layout field: {exc}') from exc
        position = raw.get('position')
        if position is not None and type(position) is not int:
            raise ValueError('batch position must be an integer page count')
        minimum = raw.get('minimum', 1)
        if type(minimum) is not int:
            raise ValueError('batch minimum must be an integer')
        return cls(raw['job'], raw['export'], int(raw['stream']), layout,
                   minimum=minimum, position=position)

    def to_request(self):
        return Request(self.job, self.export, self.stream, self.layout, self.minimum)

    def canonical(self):
        return {'job': self.job, 'export': self.export, 'stream': self.stream,
                'layout': asdict(self.layout), 'minimum': self.minimum,
                'position': self.position}


@dataclass(frozen=True)
class BatchRequest:
    batch: str
    policy: str
    items: tuple[BatchItem, ...] = field(default_factory=tuple)

    def __post_init__(self):
        checked_id(self.batch)
        if self.policy not in BATCH_POLICIES:
            raise ValueError(f'unknown batch policy: {self.policy}')
        if not 1 <= len(self.items) <= MAX_BATCH_REQUESTS:
            raise ValueError('batch must contain between 1 and 64 requests')
        jobs = [item.job for item in self.items]
        if len(set(jobs)) != len(jobs):
            raise ValueError('duplicate job in batch request')

    @classmethod
    def from_dict(cls, raw):
        if not isinstance(raw, dict):
            raise ValueError('batch request must be a JSON object')
        raw_items = raw.get('requests')
        if not isinstance(raw_items, list):
            raise ValueError('batch requires a requests list')
        policy = raw.get('policy', POLICY_TAIL_FIRST)
        return cls(raw.get('batch', ''), policy,
                   tuple(BatchItem.from_dict(item) for item in raw_items))

    def fingerprint(self):
        canonical = {'batch': self.batch, 'policy': self.policy,
                     'requests': sorted((item.canonical() for item in self.items),
                                        key=lambda row: row['job'])}
        return sha256(dumps(canonical, sort_keys=True, separators=(',', ':'),
                            ensure_ascii=True).encode()).hexdigest()

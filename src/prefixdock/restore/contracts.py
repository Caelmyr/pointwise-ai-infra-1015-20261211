from dataclasses import dataclass

from ..pagebook.contracts import TensorLayout, checked_id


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

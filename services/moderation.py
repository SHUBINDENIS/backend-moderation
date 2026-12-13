import random
import time

from config import model_delay_bounds
from repositories.predictions import PredictionRepository
from schemas import PredictionRequest


class ModerationService:
    def __init__(
        self,
        repository: PredictionRepository,
        *,
        delay_range: tuple[float, float] | None = None,
    ) -> None:
        self._repository = repository
        self._delay_range = model_delay_bounds() if delay_range is None else delay_range

    def predict(self, advertisement: PredictionRequest) -> bool:
        """True означает наличие нарушения, False – отсутствие нарушения."""
        min_delay, max_delay = self._delay_range
        if max_delay > 0:
            delay = random.uniform(min_delay, max_delay)
            if delay > 0:
                time.sleep(delay)
        has_violation = not advertisement.is_verified_seller and advertisement.images_qty == 0
        self._repository.save(advertisement.item_id, has_violation)
        return has_violation

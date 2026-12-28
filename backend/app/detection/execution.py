"""Worker authority and safe, stable diagnostic vocabulary."""
from dataclasses import dataclass
from uuid import UUID

from .contracts import DetectionError

# Two-int advisory namespace; distinct from WAL/bootstrap locks.
LOCK_CLASS = 1380205362
LOCK_ID = 1


@dataclass(frozen=True)
class ExecutionOwner:
    owner_id: UUID
    generation: int
    backend_pid: int


REASONS = {
    "empty_history_tail": "Проверка завершена. Между историей и регулярным расчётом нет подходящих событий источника. Промежуток пропущен без оценки.",
    "history_tail_pending": "Ожидаем закрытия окна или подтверждения пустого промежутка. Проверка истории и доступности данных повторится автоматически.",
    "aggregate_not_started": "Агрегат не запущен. Сначала запустите агрегат.",
    "empty_window_excluded": "Пустое окно исключено настройкой учёта периодов без событий.",
    "waiting_close_deadline": "Ожидание фиксированного срока закрытия текущего окна.",
    "aggregate_time_semantics_retired": "Прежний расчёт остановлен. Создайте новый событийный агрегат через копию и отдельный детектор.",
    "cleanup_in_progress": "Очистка истории агрегата ещё не завершена.",
    "aggregate_paused": "Агрегат на паузе; модель и позиция сохранены.",
    "managed_worker_required": "Вычисления выполняет worker. Используйте start и state.",
    "warmup_required": "Требуется явный запуск и подготовка модели.",
    "working_point_pending": "Ожидание следующей готовой точки агрегата.",
    "working_point_gap": "Ожидание отсутствующей точки; неизвестный интервал не пропускается.",
    "working_point_not_completed": "Окно ещё не завершено.",
    "aggregate_inactive": "Агрегат недоступен или архивирован.",
    "aggregate_deleted": "Агрегат удалён; дальнейший запуск запрещён.",
    "detector_kind_mismatch": "Вид детектора должен совпадать с видом агрегата.",
    "time_of_day_window_too_long": "Время суток доступно только для окна короче шести часов.",
    "insufficient_model_inputs": "Недостаточно сбалансированных входов общей модели. Расширьте историю или настройте прогрев.",
    "personal_warmup": "Сущность пока собирает личную историю для начальной нормы.",
    "no_entities": "В рассчитанном окне нет точек наблюдаемых сущностей.",
    "window_complete": "Все сущности рассчитанного окна обработаны.",
    "entity_point_cleared": "Точка сущности очищена до оценки; позиция сохранена для диагностики.",
    "start_interrupted": "Первоначальный запуск прерван. Требуется новый ручной запуск.",
    "start_failed": "Запуск не завершён. Требуется новый ручной запуск.",
    "execution_failed": "Ошибка исполнения. Требуется новый ручной запуск.",
    "invalid_model_output": "RCF вернула недопустимую оценку, степень аномальности или уверенность.",
    "invalid_explanation": "RCF вернула некорректный ориентир или вклад признака. Позиция сохранена.",
    "attribution_missing": "RCF не вернула обязательные компоненты вклада. Позиция сохранена.",
    "explanation_history_missing": "Для объяснения RCF нет предыдущих значений.",
    "temporary_unavailable": "Временная недоступность хранилища. Состояние требует повторного чтения.",
    "manual_stop": "Детектор остановлен вручную; модель и курсор сохранены.",
    "checkpoint_invalid": "Сохранённая модель повреждена или несовместима; новая модель не создаётся.",
    "history_insufficient": "Недостаточно пригодной истории для прогрева. Повторите запуск вручную после накопления данных.",
    "history_quality": "История содержит непригодные значения; проверьте качество признаков.",
    "warmup_period_insufficient": "В выбранном периоде не помещается требуемый непрерывный ряд. Расширьте период или измените параметры прогрева.",
    "warmup_canonical_coverage_missing": "В требуемой истории есть разрыв. Выберите период с непрерывным рядом рассчитанных окон.",
    "warmup_history_cleaned": "Точка в требуемой истории уже очищена. Выберите доступный период прогрева.",
    "warmup_history_pending": "Требуемые окна ещё не закрыты или не рассчитаны. Дождитесь расчёта или выберите доступный период.",
    "warmup_membership_source_unavailable": "Состав перекрывающегося окна невозможно восстановить. Выберите другой период или обычный прогрев.",
    "constant_history": "Все окна дают одинаковый набор значений. Выберите период, в котором значения меняются, или проверьте правило агрегата.",
    "rcf_warmup_capacity": "Модель RCF не смогла завершить обучение при выбранном размере выборки. Создайте детектор с большей выборкой или другим периодом прогрева.",
    "insufficient_actual_coverage": "Перекрывающиеся окна охватывают меньше восьми длительностей. Увеличьте охват истории.",
    "evaluation_before_warmup": "Заданное начало оценок раньше фактического конца прогрева. Выберите более позднее время или другой период прогрева.",
    "evaluation_in_future": "Выбранное начало оценок позже текущего серверного времени. Проверьте дату и часовой пояс.",
    "invalid_evaluation_mode": "Выберите действующий способ начала оценок.",
    "working_point_cleared": "Точка окна ранее очищена. Окно пропущено без оценки.",
    "intentional_archive": "Расчёт окна намеренно пропущен при архивировании агрегата.",
    "warmup_window_uncomputed": "В истории есть не рассчитанное окно: недостаточно пригодной истории для прогрева.",
    "execution_budget_exceeded": "Окно не рассчитано: исчерпан временной бюджет. Модель пропустила его без обучения и оценки.",
    "resource_limit": "Превышен допустимый ресурсный бюджет.",
    "ownership_lost": "Координатор потерял владение; результат вычисления отменён.",
}


FEATURE_ERRORS = {
    "division_by_zero": "В формуле произошло деление на ноль.",
    "invalid_input_type": "Входное значение имеет неподходящий тип.",
    "missing_operand": "В формуле отсутствует значение операнда.",
    "non_numeric_operand": "В формулу поступило нечисловое значение.",
    "non_finite_operand": "Вход формулы выходит за числовой диапазон.",
    "non_finite_result": "Результат вычисления выходит за числовой диапазон.",
    "invalid_clamp_bounds": "Нижняя граница ограничения выше верхней.",
}


def feature_error_info(reason, features):
    if not reason or not reason.startswith("feature_quality:"):
        return None
    key = reason.removeprefix("feature_quality:")
    feature = next((item for item in features if item.get("key") == key), {})
    message = FEATURE_ERRORS.get(feature.get("reason"), "У признака нет корректного результата.")
    return {"key": key, "message": message}


def safe_reason(reason):
    value = str(reason)
    if value in REASONS:
        return value
    if value == "source_unavailable":
        return "aggregate_inactive"
    if value.startswith(("checkpoint_", "runtime_")):
        return "checkpoint_invalid"
    if value.startswith("resource_budget"):
        return "resource_limit"
    if value.startswith(("insufficient", "history_before", "warmup_history", "historical_time_basis", "legacy_coverage")):
        return "history_insufficient"
    if value.startswith(("coverage:", "feature_", "float32_", "non_numeric:", "non_finite:",
                         "dimension_mismatch:", "constant_history", "warmup_")):
        return "history_quality"
    return "execution_failed"


def require_owner(owner):
    if not isinstance(owner, ExecutionOwner):
        raise DetectionError("managed_worker_required")


def reason_details(reason):
    """Only declared factors cross the diagnostic boundary, never raw errors."""
    prefix, _, factor = str(reason).partition(":")
    if prefix == "resource_budget" and factor in {
        "model_seconds", "model_memory", "checkpoint_bytes", "warmup_input_bytes", "model_frame_bytes",
        "warmup_windows", "preparation_seconds",
        "entity_history_k", "entity_state", "training_inputs", "entity_points",
        "entity_state_bytes", "entity_page_bytes", "coverage_search",
        "preview_rows", "statement_width", "operator_cost", "total_memory", "array_elements",
    }:
        return {"factor": factor}
    return {}

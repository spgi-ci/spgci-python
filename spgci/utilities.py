# Copyright 2026 S&P Global Energy (previously S&P Global Commodity Insights)

# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at

#       http://www.apache.org/licenses/LICENSE-2.0

# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

from typing import (
    List,
    Union,
    Any,
    TypeVar,
    Collection,
    Optional,
    Dict,
    Callable,
    Tuple,
)
from pandas import Series
from typing_extensions import TypeGuard
from enum import Enum
from datetime import date, datetime, timedelta
import re
from functools import partial
from concurrent.futures import ThreadPoolExecutor
import spgci.config
import warnings

T = TypeVar("T", bound=Enum)


_RANGE_SUFFIXES = {"_gte": ">=", "_lte": "<=", "_gt": ">", "_lt": "<"}


def _range_suffix_to_filter(field_name: str, value: Any) -> str:
    """Turn ``flowDate_gte=<v>`` style keys into ``flowDate >= "<v>"``.

    Returns "" when ``field_name`` has no range suffix or value is a collection.
    """
    for suffix, op in _RANGE_SUFFIXES.items():
        if field_name.endswith(suffix) and len(field_name) > len(suffix):
            if isinstance(value, (list, tuple, set, Series)):
                return ""
            field = field_name[: -len(suffix)]
            if isinstance(value, bool):
                return ""
            if isinstance(value, (int, float)):
                return f"{field} {op} {value}"
            return f'{field} {op} "{value}"'
    return ""


def build_filter_expression_with_strategy(
    filters: Dict[str, Any], strategy: str
) -> str:
    """
    Build a complete filter expression from a dictionary of field filters with a specified strategy.
    Args:
        filters: Dict with field names as keys and filter values as values
        strategy: The strategy to use for list_to_filter
    Returns:
        Complete filter expression string
    """
    filter_parts = []
    for field_name, items in filters.items():
        if items is not None:  # Skip None values
            if strategy == "platts":
                range_part = _range_suffix_to_filter(field_name, items)
                if range_part:
                    filter_parts.append(range_part)
                    continue
            filter_part = list_to_filter(field_name, items, strategy=strategy)
            if filter_part:  # Only add non-empty filters
                filter_parts.append(filter_part)
    return " AND ".join(filter_parts)


# Create specialized versions using partial
wrd_build_filter_expression = partial(
    build_filter_expression_with_strategy, strategy="odata"
)
build_filter_expression = partial(
    build_filter_expression_with_strategy, strategy="platts"
)


def list_to_filter(
    field_name: str,
    items: Optional[
        Union[
            Collection[str],
            Collection[float],
            Collection[T],
            Collection[date],
            Collection[bool],
            str,
            bool,
            date,
            float,
            T,
        ]
    ] = None,
    strategy: str = "platts",
) -> str:
    single_quote = "'"
    double_quote = '"'
    delim = ":" if strategy == "platts" else " eq"
    quote = f"{double_quote if strategy == 'platts' else single_quote}"
    if isinstance(items, Series):
        return convert_series_to_filterexp(field_name, items, quote)

    if not isinstance(items, (bool)) and not items:
        return ""

    if isinstance(items, bool):
        return f"{field_name}{delim} {items}"
    if isinstance(items, str):
        return f"{field_name}{delim} {quote}{items}{quote}"
    if isinstance(items, Enum):
        return f"{field_name}{delim} {quote}{items.value}{quote}"
    if isinstance(items, float) or isinstance(items, int):
        return f"{field_name}{delim} {items}"
    if isinstance(items, date):
        if strategy == "odata":
            return f"{field_name}{delim} {items}"
        else:
            return f"{field_name}{delim} {quote}{items}{quote}"

    if is_enum_list(items):
        n_items: List[str] = [x.value for x in items]
        n_items = [f"{quote}{x}{quote}" for x in n_items]
    elif is_str_list(items):
        n_items = [f"{quote}{x}{quote}" for x in items]
    elif is_bool_list(items):
        n_items = [f"{x}" for x in items]
    elif is_int_list(items):
        n_items = [str(x) for x in items]
    elif is_date_list(items):
        # if strategy == "odata":
        #     n_items = [str(x) for x in items]
        # else:
        n_items = [f"{quote}{x}{quote}" for x in items]
    else:
        raise TypeError("not supported")

    return f"{field_name} in ({','.join(n_items)})"


def odata_list_to_filter(
    field_name: str,
    items: Optional[
        Union[
            Collection[str],
            Collection[float],
            Collection[T],
            Collection[date],
            str,
            float,
            date,
            T,
        ]
    ] = None,
) -> str:
    return list_to_filter(field_name, items, strategy="odata")


def convert_series_to_filterexp(field_name: str, s: "Series[Any]", quote: str) -> str:
    if is_int_list(s):
        l = [str(x) for x in s]
    elif is_str_list(s):
        l = [f"{quote}{x}{quote}" for x in s]
    elif is_date_list(s):
        l = [f"{quote}{x}{quote}" for x in s]
    else:
        raise TypeError("series type unsupported")

    return f"{field_name} in ({','.join(l)})"


_DATE_ONLY_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _day_range(field_name: str, day: date) -> str:
    nxt = day + timedelta(days=1)
    return f'({field_name} >= "{day}" AND {field_name} < "{nxt}")'


def timestamp_list_to_filter(field_name: str, items: Any = None) -> str:
    """Like ``list_to_filter`` for timestamp columns.

    A bare date (``date`` object or ``"YYYY-MM-DD"`` string) never equals a
    stored timestamp, so it is turned into a whole-day match
    ``field >= "<d>" AND field < "<d+1>"``. ``datetime`` values, full timestamp
    strings and everything else are passed to ``list_to_filter`` unchanged.
    """

    def as_day(x: Any) -> Optional[date]:
        if isinstance(x, datetime):
            return None
        if isinstance(x, date):
            return x
        if isinstance(x, str) and _DATE_ONLY_RE.match(x):
            try:
                return date.fromisoformat(x)
            except ValueError:
                return None
        return None

    if items is None:
        return ""
    if isinstance(items, (list, tuple, set, Series)):
        days = [as_day(x) for x in items]
        if not any(d is not None for d in days):
            return list_to_filter(field_name, items)
        parts = [
            _day_range(field_name, d) if d is not None else list_to_filter(field_name, x)
            for d, x in zip(days, items)
        ]
        parts = [p for p in parts if p]
        return parts[0] if len(parts) == 1 else "(" + " OR ".join(parts) + ")"
    d = as_day(items)
    if d is None:
        return list_to_filter(field_name, items)
    return _day_range(field_name, d)


def convert_date_to_filter_exp(
    field_name: str,
    gt_param: Union[date, None],
    gte_param: Union[date, None],
    lt_param: Union[date, None],
    lte_param: Union[date, None],
    filter_params: List[str],
) -> List[str]:
    if gt_param is not None:
        filter_params.append(f'{field_name} > "{gt_param}"')
    if gte_param is not None:
        filter_params.append(f'{field_name} >= "{gte_param}"')
    if lt_param is not None:
        filter_params.append(f'{field_name} < "{lt_param}"')
    if lte_param is not None:
        filter_params.append(f'{field_name} <= "{lte_param}"')

    return filter_params


def is_enum_list(lst: Collection[Any]) -> TypeGuard[List[Enum]]:
    return all(isinstance(x, Enum) for x in lst)


def is_str_list(lst: Collection[Any]) -> TypeGuard[List[str]]:
    return all(isinstance(x, str) for x in lst)


def is_bool_list(lst: Collection[Any]) -> TypeGuard[List[bool]]:
    return all(isinstance(x, bool) for x in lst)


def is_date_list(lst: Collection[Any]) -> TypeGuard[List[date]]:
    return all(isinstance(x, date) for x in lst)


def is_int_list(lst: Collection[Any]) -> TypeGuard[List[float]]:
    return all(isinstance(x, float) for x in lst) or all(
        isinstance(x, int) for x in lst
    )


def profile_data(df):
    """Quick data profile to inform analytical decisions"""
    profile = {
        "shape": df.shape,
        "nulls": df.isnull()
        .sum()[df.isnull().sum() > 0]
        .to_dict(),  # Only show cols with nulls
        "categorical_cols": {},
        "numeric_cols": {},
        "date_cols": {},
    }

    # Categorical columns
    for col in df.select_dtypes(include=["object", "category"]):
        profile["categorical_cols"][col] = {
            "unique": df[col].nunique(),
            "top_values": df[col].value_counts().head(5).to_dict(),
        }

    # Numeric columns
    for col in df.select_dtypes(include=["number"]):
        profile["numeric_cols"][col] = df[col].describe().to_dict()

    # Date/datetime columns
    for col in df.select_dtypes(include=["datetime64", "datetime"]):
        profile["date_cols"][col] = {
            "min": df[col].min(),
            "max": df[col].max(),
            "range": str(df[col].max() - df[col].min()),
        }

    return profile


def parallel(
    *funcs: Callable[[], Any], max_workers: Optional[int] = None
) -> Tuple[Any, ...]:
    """
    Executes multiple SDK calls concurrently and returns their results as a tuple.

    Results are in the order the callables were passed. Every call runs to
    completion, so one failure does not discard the others: the failed call's
    exception is returned in its slot and a warning names which calls failed.
    Re-run only those. If every call fails, the first exception is raised.
    """
    if max_workers is None:
        max_workers = getattr(spgci.config, "parallelism", 5)

    results: List[Any] = []
    failed: List[Tuple[int, Exception]] = []

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = [executor.submit(f) for f in funcs]
        for i, future in enumerate(futures):
            try:
                results.append(future.result())
            except Exception as e:
                results.append(e)
                failed.append((i, e))

    if failed and len(failed) == len(funcs):
        raise failed[0][1]

    if failed:
        details = "; ".join(
            f"call {i} (0-indexed): {type(e).__name__}: {str(e)[:200]}"
            for i, e in failed
        )
        warnings.warn(
            f"{len(failed)} of {len(funcs)} parallel calls failed and their "
            f"slot in the result holds the exception. Re-run only those. {details}",
            RuntimeWarning,
            stacklevel=2,
        )

    return tuple(results)
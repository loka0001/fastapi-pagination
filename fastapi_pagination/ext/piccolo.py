__all__ = ["apaginate"]

from contextlib import suppress
from copy import copy
from functools import partial
from typing import Any, TypeVar, cast

from piccolo.query import Select
from piccolo.query.methods.raw import Raw
from piccolo.query.methods.select import Count
from piccolo.query.mixins import LockRowsDelegate
from piccolo.table import Table

from fastapi_pagination.bases import AbstractParams
from fastapi_pagination.config import Config
from fastapi_pagination.flow import flow, flow_expr, run_async_flow
from fastapi_pagination.flows import TotalFlow, generic_flow
from fastapi_pagination.types import AdditionalData, AsyncItemsTransformer

from .utils import generic_query_apply_params

TTable_co = TypeVar("TTable_co", bound=Table, covariant=True)


def _copy_query(query: Select[TTable_co]) -> Select[TTable_co]:
    select_cls = type(query)
    q = select_cls(query.table)

    # Copy only the delegates, they replace their clauses and never change them in place.
    # A deep copy of a where clause is broken, piccolo compares its values with a sentinel object.
    for s in select_cls.__slots__:
        with suppress(AttributeError):
            setattr(q, s, copy(getattr(query, s)))

    return q


def _create_count_query(query: Select[TTable_co]) -> Select[TTable_co] | Raw:
    if query.distinct_delegate._distinct.enabled or query.group_by_delegate._group_by:
        # the number of returned rows is not the number of matched rows
        subquery = _copy_query(query)
        subquery.lock_rows_delegate = LockRowsDelegate()

        return query.table.raw("SELECT COUNT(*) AS count FROM ({}) AS __count_query__", *subquery.querystrings)

    # only the filters matter here, order by, row locks and callbacks of the original query must not be applied
    count_query = query.table.select(Count())
    count_query.as_of_delegate = copy(query.as_of_delegate)
    count_query.where_delegate = copy(query.where_delegate)

    return count_query


@flow
def _total_flow(query: Select[TTable_co]) -> TotalFlow:
    rows = yield _create_count_query(query)

    if rows:
        return cast(int, rows[0]["count"])

    return None


async def apaginate(
    query: Select[TTable_co] | type[TTable_co],
    params: AbstractParams | None = None,
    *,
    transformer: AsyncItemsTransformer | None = None,
    additional_data: AdditionalData | None = None,
    config: Config | None = None,
) -> Any:
    if not isinstance(query, Select):
        query = query.select()

    return await run_async_flow(
        generic_flow(
            async_=True,
            total_flow=partial(_total_flow, query),
            limit_offset_flow=flow_expr(lambda raw_params: generic_query_apply_params(_copy_query(query), raw_params)),
            params=params,
            transformer=transformer,
            additional_data=additional_data,
            config=config,
        )
    )

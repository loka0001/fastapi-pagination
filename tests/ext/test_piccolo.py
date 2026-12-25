import os
from itertools import count
from pathlib import Path
from typing import Any, cast

import pytest
from piccolo.columns import Integer, Text
from piccolo.conf.apps import AppConfig, AppRegistry
from piccolo.engine import SQLiteEngine, engine_finder
from piccolo.query.functions import Count
from piccolo.table import Table
from pytest_asyncio import fixture as async_fixture

from fastapi_pagination import Page, Params, set_page
from fastapi_pagination.ext.piccolo import apaginate
from tests.base import BasePaginationTestSuite
from tests.utils import faker

_counter = count().__next__

os.environ["PICCOLO_CONF"] = __name__


class User(Table, tablename="users"):
    id = Integer(default=_counter, primary_key=True)
    name = Text(required=False, null=True)


@pytest.fixture(
    scope="session",
    params=[True, False],
    ids=["model", "query"],
)
def query(request):
    if request.param:
        return User

    return User.select().order_by(User.id)


DB = SQLiteEngine()
APP_REGISTRY = AppRegistry()

APP_CONFIG = AppConfig(
    app_name="example",
    migrations_folder_path=None,
    table_classes=[User],
)


@pytest.fixture(scope="session")
def database_url():
    return "piccolo.sqlite"


@async_fixture(scope="session")
async def engine(database_url):
    engine: SQLiteEngine = cast(SQLiteEngine, engine_finder())

    p = Path(engine.path)
    if p.exists():
        p.unlink()

    await engine.prep_database()
    await User.create_table().run()


class TestPiccolo(BasePaginationTestSuite):
    @async_fixture(scope="class")
    async def entities(self, query, client):
        await User.insert(*(User(name=faker.name()) for _ in range(100))).run()

        return await User.select()

    @pytest.fixture(scope="session")
    def app(self, builder, query, engine):
        @builder.both.default
        async def route():
            return await apaginate(query)

        return builder.build()


@pytest.mark.asyncio(loop_scope="session")
class TestPiccoloCustomQueries:
    @async_fixture(scope="class", loop_scope="session")
    async def users(self, engine):
        await User.delete(force=True).run()
        await User.insert(*(User(name=name) for name in ["a", "a", "a", "a", "b", "b", "c"])).run()

        yield await User.select().order_by(User.id)

        await User.delete(force=True).run()

    @pytest.mark.parametrize(
        ("query", "expected"),
        [
            (lambda: User.select(User.name).where(User.name == "a"), ["a", "a", "a", "a"]),
            (lambda: User.select(User.name).where(User.name.is_in(["b", "c"])).order_by(User.name), ["b", "b", "c"]),
            (
                lambda: User.select(User.name).where(User.name.not_in(["b"])).order_by(User.name),
                ["a", "a", "a", "a", "c"],
            ),
            (lambda: User.select(User.name).distinct().order_by(User.name), ["a", "b", "c"]),
            (lambda: User.select(User.name, Count()).group_by(User.name).order_by(User.name), ["a", "b", "c"]),
            (
                lambda: User.select(User.name, Count()).group_by(User.name).having(Count() > 1).order_by(User.name),
                ["a", "b"],
            ),
        ],
        ids=["where", "where-in", "where-not-in", "distinct", "group-by", "having"],
    )
    async def test_total_matches_rows(self, users, query, expected):
        with set_page(Page[Any]):
            page = await apaginate(query(), Params(page=1, size=2))

        assert page.total == len(expected)
        assert [item["name"] for item in page.items] == expected[:2]

    async def test_callback_gets_only_items(self, users):
        calls = []

        def callback(rows):
            calls.append(len(rows))
            return rows

        with set_page(Page[Any]):
            page = await apaginate(User.select().callback(callback), Params(page=1, size=2))

        assert page.total == len(users)
        assert calls == [2]

    async def test_query_is_not_modified(self, users):
        query = User.select(User.name).where(User.name == "a").order_by(User.id)
        sql = str(query)

        with set_page(Page[Any]):
            await apaginate(query, Params(page=2, size=1))

        assert str(query) == sql

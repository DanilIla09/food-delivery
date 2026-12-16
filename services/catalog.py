"""Catalog: restaurants and menus in MongoDB.

A menu is always read together with its restaurant and every cuisine describes
dishes differently, so one document per restaurant fits better than joins.
"""
import os

from fastapi import HTTPException
from pymongo import AsyncMongoClient

from common.service import create_app

db = AsyncMongoClient(os.environ.get("MONGO", "mongodb://localhost"),
                      serverSelectionTimeoutMS=2000).catalog


async def startup(app):
    return {}


app = create_app("catalog", startup)


@app.get("/restaurants")
async def restaurants(cuisine: str | None = None, tag: str | None = None):
    query = {}
    if cuisine:
        query["cuisine"] = cuisine
    if tag:
        query["menu.tags"] = tag            # multikey index over the nested array
    return await db.restaurants.find(query).sort("rating", -1).to_list(100)


@app.get("/restaurants/{restaurant_id}")
async def restaurant(restaurant_id: str):
    doc = await db.restaurants.find_one({"_id": restaurant_id})
    if not doc:
        raise HTTPException(404, "restaurant not found")
    return doc


@app.get("/search")
async def search(q: str):
    """Full-text search over dish and restaurant names."""
    return await db.restaurants.find(
        {"$text": {"$search": q}}, {"score": {"$meta": "textScore"}, "name": 1, "menu": 1}
    ).sort([("score", {"$meta": "textScore"})]).to_list(20)


@app.get("/price-stats")
async def price_stats():
    """Aggregation pipeline: average dish price by cuisine."""
    cursor = await db.restaurants.aggregate([
        {"$unwind": "$menu"},
        {"$group": {"_id": "$cuisine", "dishes": {"$sum": 1}, "avg_price": {"$avg": "$menu.price"}}},
        {"$sort": {"avg_price": -1}},
    ])
    return await cursor.to_list()

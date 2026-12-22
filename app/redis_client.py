import redis.asyncio as redis


def create_redis(url: str, max_connections: int) -> redis.Redis:
    # A blocking pool queues callers instead of failing when the (small, free-tier)
    # connection limit is reached.
    pool = redis.BlockingConnectionPool.from_url(
        url,
        max_connections=max_connections,
        timeout=10,
        decode_responses=True,
        health_check_interval=30,
    )
    return redis.Redis(connection_pool=pool)

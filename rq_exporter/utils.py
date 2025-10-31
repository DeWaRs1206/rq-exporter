"""
RQ exporter utility functions.

"""

import ssl
from redis import Redis
from redis.sentinel import Sentinel
from rq import Queue, Worker
from rq.job import JobStatus
from collections import defaultdict


def get_redis_connection(host='localhost', port='6379', db='0', sentinel=None,
                         sentinel_port='26379', sentinel_master=None, user_name=None,
                         password=None, password_file=None, url=None,
                         use_ssl=False, ssl_cert_reqs='required',
                         ssl_ca_certs=None, ssl_certfile=None, ssl_keyfile=None,
                         sentinel_use_ssl=False, sentinel_ssl_cert_reqs='required',
                         sentinel_ssl_ca_certs=None, sentinel_ssl_certfile=None,
                         sentinel_ssl_keyfile=None, sentinel_username=None, sentinel_password=None,
                         sentinel_password_file=None):
    """Get the Redis connection instance.

    Note:
        If the `url` is provided, all the other options are ignored.
        If `password_file` is provided it will be used instead of `password.`

    Args:
        host (str): Redis hostname
        port (str, int): Redis server port number
        db (str, int): Redis database number
        sentinel (str): Redis sentinel
        sentinel_port (str, int): Redis sentinel port number
        sentinel_master (str): Redis sentinel master name
        password (str): Redis password
        password_file (str): Redis password file path
        url (str): Full Redis connection URL
        use_ssl (bool): Use SSL/TLS for Redis connection
        ssl_cert_reqs (str): SSL certificate requirements ('required', 'optional', 'none')
        ssl_ca_certs (str): Path to CA certificate file
        ssl_certfile (str): Path to client certificate file
        ssl_keyfile (str): Path to client private key file
        sentinel_use_ssl (bool): Use SSL/TLS for Sentinel connection
        sentinel_ssl_cert_reqs (str): SSL certificate requirements for Sentinel
        sentinel_ssl_ca_certs (str): Path to CA certificate file for Sentinel
        sentinel_ssl_certfile (str): Path to client certificate file for Sentinel
        sentinel_ssl_keyfile (str): Path to client private key file for Sentinel
        sentinel_password (str): Sentinel password (can be different from Redis password)
        sentinel_password_file (str): Sentinel password file path

    Returns:
        redis.Redis: Redis connection instance.

    Raises:
        IOError: On errors opening the password file.

    """
    if url:
        return Redis.from_url(url)

    # Use password file if provided
    if password_file:
        with open(password_file, 'r') as f:
            password = f.read().strip()

    # Use sentinel password file if provided
    if sentinel_password_file:
        with open(sentinel_password_file, 'r') as f:
            sentinel_password = f.read().strip()
    # If no specific sentinel password, use Redis password
    elif sentinel_password is None:
        sentinel_password = password

    # Prepare SSL parameters for Redis
    ssl_params = {}
    if use_ssl:
        # Map string cert_reqs to ssl constants
        cert_reqs_map = {
            'none': ssl.CERT_NONE,
            'optional': ssl.CERT_OPTIONAL,
            'required': ssl.CERT_REQUIRED
        }
        ssl_params['ssl'] = True
        ssl_params['ssl_cert_reqs'] = cert_reqs_map.get(ssl_cert_reqs.lower(), ssl.CERT_REQUIRED)
        if ssl_ca_certs:
            ssl_params['ssl_ca_certs'] = ssl_ca_certs
        if ssl_certfile:
            ssl_params['ssl_certfile'] = ssl_certfile
        if ssl_keyfile:
            ssl_params['ssl_keyfile'] = ssl_keyfile

    if sentinel:
        # Parse sentinel addresses
        addr_list = [
            (
                url.split(':')[0],
                url.split(':')[1] if ':' in url else sentinel_port
            )
            for url in sentinel.split(",")
        ]

        # Prepare SSL parameters for Sentinel
        sentinel_kwargs = {
            'password': sentinel_password,
            'socket_timeout': 1
        }
        
        if sentinel_username:
            sentinel_kwargs['username'] = sentinel_username

        if sentinel_use_ssl:
            cert_reqs_map = {
                'none': ssl.CERT_NONE,
                'optional': ssl.CERT_OPTIONAL,
                'required': ssl.CERT_REQUIRED
            }
            sentinel_kwargs['ssl'] = True
            sentinel_kwargs['ssl_cert_reqs'] = cert_reqs_map.get(
                sentinel_ssl_cert_reqs.lower(), ssl.CERT_REQUIRED
            )
            if sentinel_ssl_ca_certs:
                sentinel_kwargs['ssl_ca_certs'] = sentinel_ssl_ca_certs
            if sentinel_ssl_certfile:
                sentinel_kwargs['ssl_certfile'] = sentinel_ssl_certfile
            if sentinel_ssl_keyfile:
                sentinel_kwargs['ssl_keyfile'] = sentinel_ssl_keyfile

        # Create Sentinel instance
        sentinel_instance = Sentinel(addr_list, sentinel_kwargs=sentinel_kwargs)
        
        # Prepare master connection parameters
        master_kwargs = {
            'password': password,
            'db': db,
            'socket_timeout': 1
        }
        if user_name:
            master_kwargs['username'] = user_name
        master_kwargs.update(ssl_params)
        
        return sentinel_instance.master_for(sentinel_master, **master_kwargs)

    return Redis(host=host, port=port, db=db, username=user_name, password=password, **ssl_params)


def get_workers_stats(connection, worker_class=None):
    """Get the RQ workers stats.

    Args:
        connection (redis.Redis): Redis connection instance.
        worker_class (type): RQ Worker class

    Returns:
        list: List of worker stats as a dict {name, queues, state}

    Raises:
        redis.exceptions.RedisError: On Redis connection errors

    """
    worker_class = worker_class if worker_class is not None else Worker

    workers = worker_class.all(connection)

    return [
        {
            'name': w.name,
            'queues': w.queue_names(),
            'state': w.get_state(),
            'successful_job_count': w.successful_job_count,
            'failed_job_count': w.failed_job_count,
            'total_working_time': w.total_working_time
        }
        for w in workers
    ]


def get_queue_jobs(connection, queue_name, queue_class=None):
    """Get the jobs by status of a Queue.

    Args:
        connection (redis.Redis): Redis connection instance.
        queue_name (str): The RQ Queue name
        queue_class (type): RQ Queue class

    Returns:
        dict: Number of jobs by job status

    Raises:
        redis.exceptions.RedisError: On Redis connection errors

    """
    queue_class = queue_class if queue_class is not None else Queue

    queue = queue_class(connection=connection, name=queue_name)

    return {
        JobStatus.QUEUED: queue.count,
        JobStatus.STARTED: queue.started_job_registry.count,
        JobStatus.FINISHED: queue.finished_job_registry.count,
        JobStatus.FAILED: queue.failed_job_registry.count,
        JobStatus.DEFERRED: queue.deferred_job_registry.count,
        JobStatus.SCHEDULED: queue.scheduled_job_registry.count
    }


def get_jobs_by_queue(connection, queue_class=None):
    """Get the current jobs by queue.

    Args:
        connection (redis.Redis): Redis connection instance.
        queue_class (type): RQ Queue class

    Returns:
        dict: Dictionary of job count by status for each queue

    Raises:
        redis.exceptions.RedisError: On Redis connection errors

    """
    queue_class = queue_class if queue_class is not None else Queue

    queues = queue_class.all(connection)

    return {
        q.name: get_queue_jobs(connection, q.name, queue_class) for q in queues
    }


def get_worker_status_by_queue(connection):
    """
    Return the number of busy and idle RQ workers per queue.

    This function inspects all workers connected to a given Redis instance
    and aggregates their state by queue. Each worker may listen to multiple
    queues, and will be counted once for each queue it is subscribed to.

    Worker states are normalized so that any state other than "busy"
    (including "idle", "suspended", or unknown values) is treated as "idle".

    Args:
        connection (redis.Redis):
            Redis connection used to fetch worker information.
        worker_class (Iterable[rq.Worker], optional):
            Iterable of RQ Worker objects. If not provided, the function will
            retrieve workers using `Worker.all(connection=connection)`.

    Returns:
        dict:
            A dictionary keyed by queue name, where each value is a dictionary
            containing counts for busy and idle workers. Example:

            {
                "default": {"busy": 2, "idle": 5},
                "low": {"busy": 0, "idle": 3},
                "email": {"busy": 1, "idle": 0}
            }

    Notes:
        - A worker subscribed to multiple queues will be counted for each queue.
        - Queues with no workers will not appear in the output.
    """
    results = defaultdict(lambda: {"busy": 0, "idle": 0})
    worker_class = Worker.all(connection=connection)

    for w in worker_class:
        state = (w.get_state() or "").lower()

        # Treat everything that isn't busy as idle
        if state != "busy":
            state = "idle"

        for q in w.queue_names():
            results[q][state] += 1

    # Convert defaultdict → dict for cleaner output
    return {q: {"busy": v["busy"], "idle": v["idle"]} for q, v in results.items()}

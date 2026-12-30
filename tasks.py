from tinyqueue import Queue

queue = Queue("jobs.db")


@queue.task(max_attempts=5)
def send_email(to: str, subject: str) -> None:
    print(f"sending {subject!r} to {to}")


if __name__ == "__main__":
    print("enqueued job", send_email.delay("ada@example.com", subject="Welcome"))


def execute_add(payload):
    a = payload["a"]
    b = payload["b"]

    return a + b


def execute_multiply(payload):
    a = payload["a"]
    b = payload["b"]

    return a * b


def execute_text_length(payload):
    text = payload["text"]

    return len(text)


def execute_task(task_type, payload):

    if task_type == "ADD":
        return execute_add(payload)

    elif task_type == "MULTIPLY":
        return execute_multiply(payload)

    elif task_type == "TEXT_LENGTH":
        return execute_text_length(payload)

    else:
        raise ValueError(
            f"Unsupported task type: {task_type}"
        )

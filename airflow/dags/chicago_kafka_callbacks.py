import logging


def any_message_exists(message):
    # Реагируем на первое непрочитанное сообщение
    return True


def ignore_message(message):
    # Логируем offset раз в 10000 смещений каждой партиции
    if (message.offset() + 1) % 10000 == 0:
        logging.info(
            f"[Consumed] partition={message.partition()}, "
            f"offset={message.offset()}"
        )

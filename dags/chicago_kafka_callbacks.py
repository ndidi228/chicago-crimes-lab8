import logging


def any_message_exists(message):
    # Реагируем на первое непрочитанное сообщение
    return True


def ignore_message(message):
    # Читаем сообщение и выводим информацию в лог
    logging.info(
        f"[Consumed] partition={message.partition()}, "
        f"offset={message.offset()}"
    )

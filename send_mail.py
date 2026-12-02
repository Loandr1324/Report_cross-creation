from config import EMAIL_CONFIG
from loguru import logger
import smtplib  # Импортируем библиотеку по работе с SMTP

# Добавляем необходимые подклассы - MIME-типы
from email.mime.multipart import MIMEMultipart  # Многокомпонентный объект
from email.mime.text import MIMEText  # Текст/HTML
from email.mime.base import MIMEBase  # Общий тип
from email import encoders  # Импортируем энкодер


def send(message=None):
    """
    Отправляем письмо

    :param message:
        {
        'Subject': str - Тема письма,
        'email_content': str - Текст письма,
        'To': list - Список с адресами получателей,
        'File_name': list - Наименование файла, которое будет отображаться в письме,
        'Temp_file': list - Наименование файла, которое будет добавлено к письму
                                (может быть пустым, если письмо без вложений),
        }
    :return:
    """
    if message is None:
        raise ValueError("Не переданы параметры письма. Передайте словарь 'message'.")

    addr_from = EMAIL_CONFIG['FROM']  # Отправитель
    addr_to = message.get('To') or []  # Получатель
    if not addr_to:
        raise ValueError("Не указаны получатели письма ('To').")
    password = EMAIL_CONFIG['PSW']  # Пароль

    logger.info(f"Отправляем письмо на адреса: {addr_to}")

    msg = MIMEMultipart()  # Создаем сообщение
    msg['From'] = addr_from  # Адресат
    msg['To'] = ','.join(addr_to)  # Получатель
    msg['Subject'] = message['Subject']  # Тема сообщения

    # Текст сообщения в формате html
    email_content = message['email_content']

    msg.attach(MIMEText(email_content, 'html'))  # Добавляем в сообщение html

    # Присоединяем файлы к письму (для письма об ошибке вложений может не быть)
    for file_name in message.get('Temp_file') or []:
        part = MIMEBase('application', "octet-stream")
        with open(file_name, "rb") as file:
            part.set_payload(file.read())
        encoders.encode_base64(part)
        part.add_header('Content-Disposition', 'attachment', filename=('utf-8', 'fr', file_name))
        msg.attach(part)

    server = smtplib.SMTP_SSL('smtp.yandex.ru', 465, timeout=30)  # Создаем объект SMTP
    server.login(addr_from, password)  # Получаем доступ
    server.send_message(msg)  # Отправляем сообщение
    server.quit()  # Выходим

    logger.info("Письмо отправлено")
    return


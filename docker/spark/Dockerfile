FROM spark-base:latest

LABEL author="Angel Uriel Pina Aguilar" email="urielpinag@iteso.mx"
LABEL project="Smart Parking Streaming Pipeline"

USER root

RUN pip3 install --no-cache-dir kafka-python python-dotenv

WORKDIR /opt/spark/work-dir
ENV PYTHONPATH=/opt/spark/work-dir/src

EXPOSE 4040

CMD ["tail", "-f", "/dev/null"]

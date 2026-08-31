FROM cnfldemos/flink-kafka:1.19.1-scala_2.12-java17

USER root

RUN apt-get update && \
    apt-get install -y python3 python3-pip && \
    pip3 install apache-flink==1.19.1 scikit-learn joblib && \
    rm -rf /var/lib/apt/lists/*

RUN mkdir -p /opt/flink/usrlib

COPY flink-usrlib/heat_index_udf.py /opt/flink/usrlib/heat_index_udf.py
COPY flink-usrlib/train_and_save.py /opt/flink/usrlib/train_and_save.py

RUN printf '\npython.executable: /usr/bin/python3\n' >> /opt/flink/conf/flink-conf.yaml

RUN ln -s /usr/bin/python3 /usr/bin/python

ENV PYTHONPATH=/opt/flink/usrlib:$PYTHONPATH

USER flink
FROM apache/spark:3.5.3
USER root
WORKDIR /opt/spark-app
# Copy app code
COPY app.py /opt/spark-app/app.py
COPY submit.sh /opt/spark-app/submit.sh
RUN chmod +x /opt/spark-app/submit.sh
# Logging config (optional) - commented out due to build context limitation
# COPY ../conf/log4j2.properties /opt/spark/conf/log4j2.properties

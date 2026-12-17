FROM nginx:1.27-alpine
ENV LIKEFLOW_THUMB_RATE=64r/s LIKEFLOW_THUMB_BURST=16 LIKEFLOW_THUMB_LIMIT_DRY_RUN=on
ENV NGINX_ENVSUBST_FILTER=^LIKEFLOW_
COPY deploy/s5/nginx.conf /etc/nginx/templates/default.conf.template
COPY thumb-front/dist/ /usr/share/nginx/html/

FROM nginx:1.27-alpine
COPY deploy/s5/nginx.conf /etc/nginx/conf.d/default.conf
COPY thumb-front/dist/ /usr/share/nginx/html/

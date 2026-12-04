FROM nginx:alpine

RUN mkdir -p /etc/nginx/generated /etc/nginx/generated/apps
COPY nginx.conf /etc/nginx/conf.d/default.conf
COPY generated/upstreams.conf /etc/nginx/generated/upstreams.conf

EXPOSE 8080

CMD ["nginx", "-g", "daemon off;"]

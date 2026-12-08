FROM node:24-slim

WORKDIR /app
COPY server.ts apply.ts ./

USER node
EXPOSE 8081

CMD ["node", "/app/server.ts"]

# Production image
FROM node:22-alpine AS base
ENV NODE_ENV=production
WORKDIR /app

# Install dependencies first so source changes do not bust the layer cache.
COPY package.json package-lock.json ./
COPY packages/shared/package.json packages/shared/package.json
COPY api/package.json api/package.json
COPY worker/package.json worker/package.json
RUN npm ci --omit=dev --no-audit --no-fund

COPY packages/shared packages/shared
COPY api api

USER node
EXPOSE 3000

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:3000/healthz').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

CMD ["node", "api/src/index.js"]

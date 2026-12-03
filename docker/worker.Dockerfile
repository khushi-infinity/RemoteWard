# Production image
FROM node:22-alpine AS base
ENV NODE_ENV=production
WORKDIR /app

COPY package.json package-lock.json ./
COPY packages/shared/package.json packages/shared/package.json
COPY api/package.json api/package.json
COPY worker/package.json worker/package.json
RUN npm ci --omit=dev --no-audit --no-fund

COPY packages/shared packages/shared
COPY worker worker

USER node
EXPOSE 3001

HEALTHCHECK --interval=15s --timeout=3s --start-period=10s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:3001/healthz').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

# Graceful shutdown: the worker keeps a 60s pod termination budget.
CMD ["node", "worker/src/index.js"]

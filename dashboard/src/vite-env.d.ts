/// <reference types="vite/client" />
/// <reference types="vitest/globals" />

interface ImportMetaEnv {
  readonly VITE_API_BASE_URL: string
  readonly VITE_DISPLAY_TIMEZONE?: string
}

interface ImportMeta {
  readonly env: ImportMetaEnv
}

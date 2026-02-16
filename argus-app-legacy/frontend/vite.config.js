import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'
import path from 'path'

// https://vitejs.dev/config/
export default defineConfig({
  plugins: [react()],
  
  // Base path for production assets
  // Assets will be served from /assets/ by FastAPI
  base: '/',
  
  server: {
    proxy: {
      '/api': {
        target: 'http://127.0.0.1:8000',
        changeOrigin: true,
        secure: false,
      }
    }
  },
  
  build: {
    // Build output stays in frontend/dist (standard Vite convention)
    outDir: 'dist',
    emptyOutDir: true,
    
    // Generate asset manifest for cache busting
    manifest: true,
    
    // Ensure assets are in a predictable location
    assetsDir: 'assets',
    
    rollupOptions: {
      input: {
        main: path.resolve(__dirname, 'index.html'),
      },
    },
  },
  
  resolve: {
    alias: {
      '@': path.resolve(__dirname, './src'),
    },
  },
})


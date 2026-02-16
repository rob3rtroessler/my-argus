#!/bin/bash
# =============================================================================
# Argus Build Script
# 
# Builds the React frontend for production deployment.
# Run this BEFORE deploying to Databricks.
# =============================================================================

set -e  # Exit on error

echo "🏗️  Building Argus Frontend..."

# Navigate to frontend directory
cd "$(dirname "$0")/frontend"

# Install dependencies (if needed)
if [ ! -d "node_modules" ]; then
    echo "📦 Installing npm dependencies..."
    npm install
fi

# Build the React app
echo "⚛️  Building React app..."
npm run build

# Verify the build
if [ -f "dist/index.html" ]; then
    echo "✅ Build successful!"
    echo "   Output: frontend/dist/"
    echo ""
    echo "📁 Built files:"
    ls -la dist/
else
    echo "❌ Build failed - index.html not found"
    exit 1
fi

echo ""
echo "🚀 Ready for deployment!"
echo "   1. git add frontend/dist/"
echo "   2. git commit -m 'Build frontend'"
echo "   3. git push"
echo "   4. databricks apps deploy ..."


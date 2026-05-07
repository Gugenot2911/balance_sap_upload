from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
from typing import List, Dict, Any
import logging
from datetime import datetime
import os

# Импорт кэширующего модуля
from balance_cache import Balance, preload_all_data, get_cache_status, cache

# Настройка логирования
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Создание FastAPI приложения
app = FastAPI(
    title="Balance API with Cache",
    description="API для работы с балансами с предзагрузкой в RAM",
    version="2.0.0",
    docs_url="/api/docs",
    redoc_url="/api/redoc"
)

# CORS
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# ============================================================================
# ПРЕДЗАГРУЗКА ДАННЫХ ПРИ СТАРТЕ
# ============================================================================

@app.on_event("startup")
async def startup_event():
    """Выполняется при запуске сервера"""
    logger.info("Starting server and preloading data...")
    preload_all_data()  # Загружаем все Excel файлы в RAM


@app.on_event("shutdown")
async def shutdown_event():
    """Выполняется при остановке сервера"""
    logger.info("Shutting down server...")
    cache.clear()  # Очищаем кэш


# ============================================================================
# МОДЕЛИ ДАННЫХ
# ============================================================================

class ReportItem(BaseModel):
    id: str
    type: str
    destination: str


class ReportRequest(BaseModel):
    items: List[ReportItem]
    reportName: str


# ============================================================================
# ОСНОВНЫЕ МАРШРУТЫ
# ============================================================================

@app.get("/")
async def root():
    return {
        "message": "Balance API with RAM Cache",
        "status": "running",
        "cache_loaded": len(cache.cache) > 0,
        "docs": "/api/docs"
    }


@app.get("/balance/{site_name}")
async def get_balance(site_name: str):
    """Получение баланса ОС и возвратов - данные из RAM"""
    try:
        balance_site = Balance(site_name=site_name)

        # Данные берутся напрямую из RAM (кэша)
        balance_data = balance_site.sap_os()
        refund_data = balance_site.refund()

        return {
            "balance_site": balance_data.to_dicts() if len(balance_data) > 0 else [],
            "refund_logistic": refund_data.to_dicts() if len(refund_data) > 0 else []
        }
    except Exception as e:
        logger.error(f"Error in get_balance: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/storage/{site_name}")
async def get_storage(site_name: str):
    """Получение данных склада ТМЦ - данные из RAM"""
    try:
        balance_site = Balance(site_name=[site_name])
        storage_data = balance_site.sap_tmc()

        # Удаляем колонку если есть
        if len(storage_data) > 0 and 'Дата приобретения' in storage_data.columns:
            storage_data = storage_data.drop(['Дата приобретения'])

        return storage_data.to_dicts() if len(storage_data) > 0 else []
    except Exception as e:
        logger.error(f"Error in get_storage: {e}")
        raise HTTPException(status_code=500, detail=str(e))


@app.post("/report")
async def create_report(report_request: ReportRequest):
    """Создание отчета"""
    try:
        data = report_request.dict()
        report_name = data.get('reportName', '')

        logger.info(f"Creating report: {report_name}")
        logger.info(f"Items: {len(data.get('items', []))}")

        # Здесь должна быть логика создания отчета
        # df_report.new_report(data=data, file_name=report_name)

        return {
            'status': 'success',
            'message': 'Report created',
            'reportName': report_name,
            'itemCount': len(data.get('items', []))
        }
    except Exception as e:
        logger.error(f"Error creating report: {e}")
        raise HTTPException(status_code=400, detail=str(e))


@app.get("/name_report")
async def get_reports():
    """Получение списка отчетов"""
    try:
        # Здесь должна быть логика получения отчетов
        # file_name = df_report.files
        # report = df_report.read_reports(file_name, as_dataframes=False)

        return {"reports": [], "message": "Reports endpoint"}
    except Exception as e:
        logger.error(f"Error getting reports: {e}")
        raise HTTPException(status_code=500, detail=str(e))


# ============================================================================
# СЛУЖЕБНЫЕ МАРШРУТЫ
# ============================================================================

@app.get("/admin/status")
async def server_status():
    """Статус сервера и кэша"""
    return {
        "status": "running",
        "timestamp": datetime.now().isoformat(),
        "cache": get_cache_status()
    }


@app.post("/admin/cache/refresh")
async def refresh_cache():
    """Принудительное обновление кэша"""
    logger.info("Refreshing cache...")
    cache.clear()
    preload_all_data()
    return {
        "status": "success",
        "message": "Cache refreshed",
        "timestamp": datetime.now().isoformat()
    }


@app.get("/admin/health")
async def health_check():
    """Проверка здоровья сервера"""
    return {
        "status": "healthy",
        "cache_loaded": len(cache.cache) > 0,
        "cached_files": list(cache.cache.keys()),
        "timestamp": datetime.now().isoformat()
    }


# ============================================================================
# ЗАПУСК
# ============================================================================

if __name__ == '__main__':
    import uvicorn

    logger.info("=" * 60)
    logger.info("Starting Balance API Server")
    logger.info("=" * 60)

    uvicorn.run(
        "main:app",
        host='0.0.0.0',
        port=8000,
        reload=False,
        log_level="info"
    )
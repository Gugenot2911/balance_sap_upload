import polars as pl
import os
from datetime import datetime, timedelta
from typing import Dict, Any, List, Union
import hashlib
import threading
import time
from pathlib import Path

# ============================================================================
# КОНФИГУРАЦИЯ
# ============================================================================

BASE_PATH = Path('//corp.tele2.ru/NSMRFolders/MR_LOGISTIC/Новосибирск')
CACHE_TTL_HOURS = 24  # Время жизни кэша в часах


# ============================================================================
# КЛАСС КЭШИРОВАНИЯ
# ============================================================================

class BalanceCache:
    """Кэш для Excel файлов с предзагрузкой при старте"""

    def __init__(self, ttl_hours: int = 24):
        self.ttl_seconds = ttl_hours * 3600
        self.cache: Dict[str, Dict[str, Any]] = {}  # Основное хранилище
        self.file_hashes: Dict[str, str] = {}  # Хэши файлов
        self.load_times: Dict[str, float] = {}  # Время загрузки
        self.lock = threading.Lock()  # Для потокобезопасности

    def _compute_hash(self, file_path: str) -> str:
        """Вычисляет MD5 хэш файла"""
        try:
            with open(file_path, 'rb') as f:
                return hashlib.md5(f.read()).hexdigest()
        except:
            return ""

    def _is_fresh(self, cache_key: str, file_path: str) -> bool:
        """Проверяет актуальность кэша"""
        if cache_key not in self.cache:
            return False

        # Проверяем TTL
        if time.time() - self.load_times.get(cache_key, 0) > self.ttl_seconds:
            return False

        # Проверяем изменение файла
        current_hash = self._compute_hash(file_path)
        if current_hash != self.file_hashes.get(cache_key, ""):
            return False

        return True

    def load_file(self, cache_key: str, file_path: str, columns: List[int] = None) -> pl.DataFrame:
        """Загружает файл в кэш"""
        with self.lock:
            try:
                print(f"Loading {cache_key} from {file_path}")

                # Читаем Excel
                if columns:
                    df = pl.read_excel(file_path, columns=columns)
                else:
                    df = pl.read_excel(file_path)

                # Сохраняем в кэш
                self.cache[cache_key] = {
                    'data': df,
                    'columns': df.columns
                }
                self.file_hashes[cache_key] = self._compute_hash(file_path)
                self.load_times[cache_key] = time.time()

                print(f"Loaded {len(df)} rows for {cache_key}")
                return df

            except Exception as e:
                print(f"Error loading {cache_key}: {e}")
                return pl.DataFrame()

    def get_data(self, cache_key: str, file_path: str, columns: List[int] = None) -> pl.DataFrame:
        """Получает данные из кэша или загружает если устарели"""
        if not self._is_fresh(cache_key, file_path):
            return self.load_file(cache_key, file_path, columns)

        # Возвращаем из кэша
        return self.cache[cache_key]['data']

    def refresh_all(self, files_to_load: List[tuple]):
        """Принудительно обновляет все файлы"""
        for cache_key, file_path, columns in files_to_load:
            self.load_file(cache_key, file_path, columns)

    def clear(self):
        """Очищает кэш"""
        with self.lock:
            self.cache.clear()
            self.file_hashes.clear()
            self.load_times.clear()
            print("Cache cleared")

    def get_stats(self) -> Dict[str, Any]:
        """Возвращает статистику кэша"""
        with self.lock:
            return {
                "cache_size": len(self.cache),
                "ttl_hours": self.ttl_seconds / 3600,
                "cached_files": list(self.cache.keys()),
                "last_update": datetime.now().isoformat()
            }


# ============================================================================
# ГЛОБАЛЬНЫЙ ЭКЗЕМПЛЯР КЭША
# ============================================================================

cache = BalanceCache(ttl_hours=CACHE_TTL_HOURS)


# ============================================================================
# КЛАСС BALANCE С ИСПОЛЬЗОВАНИЕМ КЭША
# ============================================================================

class Balance:
    def __init__(self, site_name: Union[str, List[str]]):
        if isinstance(site_name, str):
            self.site_names = [site_name]
        else:
            self.site_names = list(site_name)

    def _get_latest_file(self, folder: str, prefix: str) -> Path:
        """Находит самый свежий файл в папке"""
        search_path = BASE_PATH / folder

        if not search_path.exists():
            return Path()

        # Находим все файлы с нужным префиксом
        files = [f for f in search_path.iterdir()
                 if f.name.startswith(prefix) and f.suffix == '.xlsx']

        if not files:
            return Path()

        # Сортируем по дате в имени файла
        def get_date(f: Path):
            try:
                # Извлекаем дату из имени (формат: ..._07.05.2026.xlsx)
                date_str = f.stem.split('_')[-1]
                return datetime.strptime(date_str, '%d.%m.%Y')
            except:
                return datetime.min

        files.sort(key=get_date)
        return files[-1]

    def _get_os_file(self) -> Path:
        """Путь к файлу ОС"""
        return self._get_latest_file('Остатки', '2540_остатки_ОС_Kryon_')

    def _get_tmc_file(self) -> Path:
        """Путь к файлу ТМЦ"""
        return self._get_latest_file('Остатки', '2540_остатки_ТМЦ_Kryon_')

    def _get_refund_file(self) -> Path:
        """Путь к файлу возвратов"""
        refund_path = BASE_PATH / 'Возврат' / 'IN 2025 Актуальный новый.xlsx'
        return refund_path if refund_path.exists() else Path()

    def sap_os(self, re_filter: str = '') -> pl.DataFrame:
        """Получение данных ОС из кэша"""
        file_path = self._get_os_file()

        if not file_path.exists():
            print(f"OS file not found")
            return pl.DataFrame()

        # Ключ кэша для ОС
        cache_key = f"os_{self._get_file_hash(str(file_path))}"

        # Загружаем данные из кэша
        df = cache.get_data(
            cache_key=cache_key,
            file_path=str(file_path),
            columns=[3, 4, 6, 13, 14]  # Номера колонок
        )

        if len(df) == 0:
            return pl.DataFrame()

        # Переименовываем колонки
        df = df.rename({"Номер партии": "Партия"})

        # Фильтруем по сайту
        df = df.filter(
            (pl.col('Субномер') == '0') &
            (pl.col('Сайт').is_in(self.site_names))
        ).drop(['Субномер'])

        # Дополнительная фильтрация по тексту
        if re_filter:
            df = df.filter(pl.col('Название основного средства').str.contains(r'(?i)' + re_filter))

        return df

    def sap_tmc(self, re_filter: str = '') -> pl.DataFrame:
        """Получение данных ТМЦ из кэша"""
        file_path = self._get_tmc_file()

        if not file_path.exists():
            print(f"TMC file not found")
            return pl.DataFrame()

        # Ключ кэша для ТМЦ
        cache_key = f"tmc_{self._get_file_hash(str(file_path))}"

        # Загружаем данные из кэша
        df = cache.get_data(
            cache_key=cache_key,
            file_path=str(file_path),
            columns=[3, 4, 8, 9, 10, 20, 21]
        )

        if len(df) == 0:
            return pl.DataFrame()

        # Фильтруем по складу (сайту)
        df = df.filter(pl.col('Склад').is_in(self.site_names))

        # Дополнительная фильтрация
        if re_filter:
            df = df.filter(pl.col('КрТекстМатериала').str.contains(r'(?i)' + re_filter))

        # Разворачиваем кратные позиции
        if 'Количество запаса в партии' in df.columns:
            df = (
                df.with_columns(pl.all().repeat_by("Количество запаса в партии"))
                .explode(pl.all())
                .with_columns(pl.lit(1).alias("Количество запаса в партии"))
            )

        return df

    def refund(self, contractor: str = 'ОТС') -> pl.DataFrame:
        """Получение данных возвратов из кэша"""
        file_path = self._get_refund_file()

        if not file_path.exists():
            print(f"Refund file not found")
            return pl.DataFrame()

        # Ключ кэша для возвратов
        cache_key = f"refund_{self._get_file_hash(str(file_path))}"

        # Загружаем данные из кэша
        df = cache.get_data(
            cache_key=cache_key,
            file_path=str(file_path),
            columns=['ОС', 'Название основного средства', 'БС', 'Куда ',
                     'Код ПО', 'Кол-во', 'Комментарий логиста', '№ заявки']
        )

        if len(df) == 0:
            return pl.DataFrame()

        # Словарь соответствия подрядчиков
        storage_map = {
            "ОТС": 'KZ01|K026',
            "НТК": 'KZ02|K046',
            "Лаукар": 'KZ03|K018'
        }

        pattern = storage_map.get(contractor, 'KZ01|K026')

        # Фильтруем по подрядчику и сайту
        df = df.filter(
            pl.col('Код ПО').str.contains(r'(?i)' + pattern)
        ).filter(pl.col('БС').is_in(self.site_names))

        return df

    def _get_file_hash(self, file_path: str) -> str:
        """Вспомогательный метод для получения хэша файла"""
        try:
            with open(file_path, 'rb') as f:
                return hashlib.md5(f.read()).hexdigest()[:16]  # Берем первые 16 символов
        except:
            return ""


# ============================================================================
# ФУНКЦИЯ ПРЕДЗАГРУЗКИ ВСЕХ ДАННЫХ
# ============================================================================

def preload_all_data():
    """Предзагружает все Excel файлы в RAM при запуске сервера"""
    print("\n" + "=" * 60)
    print("PRELOADING ALL EXCEL FILES INTO RAM")
    print("=" * 60)

    temp_balance = Balance(site_name=['KZ01'])  # Временный объект для доступа к методам

    # Список файлов для загрузки
    files_to_load = []

    # 1. Файл ОС
    os_file = temp_balance._get_os_file()
    if os_file.exists():
        files_to_load.append((
            f"os_{temp_balance._get_file_hash(str(os_file))}",
            str(os_file),
            [3, 4, 6, 13, 14]
        ))
        print(f"✓ Found OS file: {os_file.name}")
    else:
        print(f"✗ OS file not found")

    # 2. Файл ТМЦ
    tmc_file = temp_balance._get_tmc_file()
    if tmc_file.exists():
        files_to_load.append((
            f"tmc_{temp_balance._get_file_hash(str(tmc_file))}",
            str(tmc_file),
            [3, 4, 8, 9, 10, 20, 21]
        ))
        print(f"✓ Found TMC file: {tmc_file.name}")
    else:
        print(f"✗ TMC file not found")

    # 3. Файл возвратов
    refund_file = temp_balance._get_refund_file()
    if refund_file.exists():
        files_to_load.append((
            f"refund_{temp_balance._get_file_hash(str(refund_file))}",
            str(refund_file),
            None
        ))
        print(f"✓ Found Refund file: {refund_file.name}")
    else:
        print(f"✗ Refund file not found")

    # Загружаем все файлы
    print("\nLoading files into RAM...")
    for cache_key, file_path, columns in files_to_load:
        cache.load_file(cache_key, file_path, columns)

    print("\n" + "=" * 60)
    print(f"PRELOAD COMPLETE. Loaded {len(cache.cache)} files into RAM")
    print(f"Cache TTL: {CACHE_TTL_HOURS} hours")
    print(f"Memory usage: {get_memory_usage()} MB")
    print("=" * 60 + "\n")


def get_memory_usage() -> float:
    """Получает использование памяти процессом"""
    try:
        import psutil
        process = psutil.Process()
        return process.memory_info().rss / 1024 / 1024
    except:
        return 0.0


def get_cache_status() -> Dict[str, Any]:
    """Возвращает статус кэша"""
    return cache.get_stats()
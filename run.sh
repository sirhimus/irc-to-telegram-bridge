# Запускает бота и поднимает его снова, если он упал: bash run.sh
cd "$(dirname "$0")" || exit 1
settings="${BRIDGE_ENV:-$HOME/bridge.env}"
if [ ! -r "$settings" ]; then
    echo "Нет файла настроек $settings, см. TERMUX.md"
    exit 1
fi
. "$settings"
command -v termux-wake-lock >/dev/null && termux-wake-lock
trap 'exit 0' INT TERM
while true; do
    python3 -u bot.py
    code=$?
    # 0 - остановили вручную, 2 - ошибка в настройках, 3 - уже запущена другая копия
    case $code in 0|2|3) exit $code ;; esac
    echo "Бот упал (код $code), перезапуск через ${RESTART_DELAY:-10} секунд"
    sleep "${RESTART_DELAY:-10}"
done

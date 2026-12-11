# Сборка пакета управляемого агента

Исходник Fluent Bit не меняется. Linux binary берётся из образа
`fluent/fluent-bit:5.2.1` по digest в `Dockerfile.linux`; Windows EXE и DLL —
из официального ZIP с SHA-256, проверяемой `build_msi.py`. Версии Python
зависимостей закреплены в `requirements-linux.txt` и
`requirements-windows.txt`.

Linux: из корня проекта создать отдельный Docker Buildx builder типа
`docker-container` и собрать `managed_agent/packaging/Dockerfile.linux`
с контекстом `.` и `--target package --output type=local,dest=dist/managed-agent`.
Кэш builder хранить отдельно от общего
окружения и после сборки удалить только собственный builder. Внутренний
`build_debs.py` создаёт три пакета и manifest с digest источника, версией,
commit и хешем Fluent Bit binary.

Rocky Linux 9.5/10.3 x86_64: тем же изолированным Buildx builder собрать
`managed_agent/packaging/Dockerfile.rpm` с контекстом `.` и
`--target package --output type=local,dest=<каталог артефактов>`.
Скрипт `build_rpm.py` создаёт один файл
`diploma-managed-agent-0.1.10-1.x86_64.rpm` для обеих систем. Сборочный smoke
идёт на glibc 2.34; встроенная в wheel `libgcc_s.so.1` исключена из
PyInstaller bundle, чтобы использовать системную библиотеку Rocky 9.5.
Проверять один и тот же SHA-256 файла при установке в оба целевых Docker-контейнера. Пакетные скрипты не запрашивают ввод: после `dpkg -i` либо `rpm -Uvh` администратор отдельно запускает `/opt/diploma-managed-agent/managed-agent setup`. Перед стартом новой службы прежнее состояние переводится на `root` с отказом при ссылках/неожиданных файлах; очередь и курсоры сохраняются.

Windows 11 x64: установить закреплённые Python зависимости в отдельный venv
по `requirements-windows.txt`, собрать `agent_entry.py` через PyInstaller
`--onedir --hidden-import win32timezone --paths .`, скачать официальный
`fluent-bit-5.2.1-win64.zip`, затем запустить `build_msi.py --agent-dir
<PyInstaller/dist/managed-agent> --fluent-zip <ZIP> --wix <WiX 6.0.2>
--work .test_runs/runs/<run-id>/wix --output
dist/managed-agent/diploma-managed-agent_0.1.10_windows11_x64.msi`.
Если официальный ZIP временно недоступен, сборщик принимает только ранее
проверенный MSI с закреплённым SHA-256 через `--prior-msi` и извлечённые из
него EXE/DLL через `--fluent-extracted`. Бинарники должны совпасть с
закреплёнными хешами Fluent Bit 5.2.1; их исходный код не меняется.
WiX `msi validate` проверяет таблицы MSI. Для сборки защитного действия MSI нужен 64-битный компилятор .NET Framework `C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe`. MSI предлагает новый конечный каталог под существующим защищённым родителем либо пустой защищённый каталог внутри 64-битного `Program Files`, рано отклоняет небезопасные права существующих родителей и создаёт `state` внутри него; после установки администратор в повышенном PowerShell запускает `& '<выбранный каталог>\managed-agent.exe' setup`. Рабочий каталог сборки и кэш
должны находиться в `.test_runs/runs/<run-id>/`.

После сборки всех пяти файлов сформировать `SHA256SUMS-0.1.10.txt` из их SHA-256 и выполнить `python -B scripts/check_managed_packages.py`: проверка сравнит реальные файлы и манифест со списком загрузок в UI.

Для 0.1.10 проверять чистую установку на затронутых ОС; переход с прежних выпусков не входит в TASK-62.
Текущий контракт и ограничения установки — в `docs/managed-agent-install.md`
и `docs/managed-agent-contract.md`; результаты принятой TASK-51 закреплены
в `harness/branches/branch1/plan1.md`. Выпуск 0.1.8 включает диагностику пробы и порядковый номер записи в `delivery_id`. Выпуск 0.1.7 переносит настройку адреса/CA/кода на хост, меняет рабочие идентичности процессов на `root`/`LocalSystem` и сохраняет всю новую Windows-установку в выбранном каталоге. Выпуск 0.1.6 добавляет служебные
координаты Tail и снимок исходной части для TASK-54; выпуск 0.1.5 включает
HTTPS-путь TASK-52 и исправляет освобождение Windows cursor DB после разовой пробы Tail;
файлы 0.1.2 и 0.1.3 сохраняются отдельно для проверки обновления.

# Сборка пакета управляемого агента

Исходник Fluent Bit не меняется. Linux binary берётся из образа
`fluent/fluent-bit:5.2.1` по digest в `Dockerfile.linux`; Windows EXE и DLL —
из официального ZIP с SHA-256, проверяемой `build_msi.py`. Версии Python
зависимостей закреплены в `requirements-linux.txt` и
`requirements-windows.txt`.

Выпуск 0.1.11 собирается из одного состояния исходников для шести ОС.
Для Linux из корня проекта создать отдельный Docker Buildx builder типа
`docker-container` с собственным кэшем. Сохранить инвентарь Docker до
сборки и проверить его после удаления своего builder по
[правилам очистки](../../harness/resource-policy.md).
В примере `$builder` обозначает его уникальное имя, `$run` — абсолютный путь
своего каталога `.test_runs/runs/<run-id>/`.

```powershell
docker buildx build --builder $builder --platform linux/amd64 -f managed_agent/packaging/Dockerfile.linux --target package --output "type=local,dest=$run/linux" .
docker buildx build --builder $builder --platform linux/amd64 -f managed_agent/packaging/Dockerfile.rpm --target package --output "type=local,dest=$run/rpm" .
```

`build_debs.py` создаёт три DEB для Ubuntu 24.04, Ubuntu 26.04 и Debian 13.
В каждый пакет входит `BUILD-MANIFEST.json` с целевой ОС, версией агента,
digest исходного образа, версией, commit и SHA-256 бинарника Fluent Bit.

Rocky Linux 9.5/10.3 x86_64: тем же изолированным Buildx builder собрать
`managed_agent/packaging/Dockerfile.rpm` с контекстом `.` и
`--target package --output type=local,dest=<каталог артефактов>`.
Скрипт `build_rpm.py` создаёт один файл
`diploma-managed-agent-0.1.11-1.x86_64.rpm` для обеих систем.
Сборщик отключает автоматический `strip` готовых бинарников в RPM.
Перед выдачей пакета он извлекает из него `managed-agent`, `fluent-bit` и
`BUILD-MANIFEST.json` через `rpm2cpio` и `cpio` и сверяет SHA-256 каждого
файла с исходным содержимым. При расхождении сборка завершается ошибкой.
Сборочный smoke идёт на glibc 2.34. Встроенная в wheel `libgcc_s.so.1` исключена из
PyInstaller bundle, чтобы использовать системную библиотеку Rocky 9.5.
Для Linux проверяется чистая установка через `dpkg -i` или `rpm -ivh`.
На обеих Rocky Linux использовать один и тот же файл с одинаковым SHA-256.
Сначала проверить `/opt/diploma-managed-agent/managed-agent version`,
затем запустить `/opt/diploma-managed-agent/managed-agent setup`.
Миграция действующих установок Linux в этот выпуск не входит.

В MSI 0.1.11 рабочие файловые входы Windows (`file`, `glob`) используют
`Flush 0.7` и отдельное соединение Secure Forward для каждой группы.
Для пробы, дренирования очереди и Windows Event Log сохраняется `Flush 0.1`.
Это интервал отправки Fluent Bit. Время до сохранения события также зависит
от чтения файла, подтверждения доставки и обработки на сервере.

Для Windows 11 x64 установить закреплённые Python-зависимости в отдельный venv
по `requirements-windows.txt` и взять WiX 6.0.2 с `WixToolset.UI.wixext` той же
версии. Из корня проекта собрать только MSI. Ниже `$run` — абсолютный путь
собственного каталога `.test_runs/runs/<run-id>/`, куда также направлены
временные файлы и кэши. `$python` и `$wix` указывают на исполняемые файлы
этого окружения, `$zip` — на официальный `fluent-bit-5.2.1-win64.zip`.

```powershell
& $python -B -m PyInstaller --onedir --name managed-agent --hidden-import win32timezone --paths . --specpath $run --workpath "$run/build" --distpath "$run/dist" managed_agent/packaging/agent_entry.py
$msi = "$run/diploma-managed-agent_0.1.11_windows11_x64.msi"
& $python -B managed_agent/packaging/build_msi.py --agent-dir "$run/dist/managed-agent" --fluent-zip $zip --wix $wix --work "$run/wix" --output $msi
& $wix msi validate $msi
& "$run/wix/payload/managed-agent.exe" version
```

Если официальный ZIP временно недоступен, сборщик принимает только ранее
проверенный MSI с закреплённым SHA-256 через `--prior-msi` и извлечённые из
него EXE/DLL через `--fluent-extracted` вместо `--fluent-zip`. Для этого
скопировать MSI 0.1.10 в `$run`, проверить его по `SHA256SUMS-0.1.10.txt`,
извлечь файлы командой `& $wix msi decompile -sui -x "$run/old" -o "$run/old.wxs" $prior`
и по соответствию `File/@Name` и `File/@Id` из `old.wxs` скопировать из
`$run/old/File` два файла под именами `fluent-bit.exe` и `fluent-bit.dll` в
отдельную подпапку `$run`. Сборщик сверяет оба хеша с Fluent Bit 5.2.1.

WiX `msi validate` проверяет таблицы MSI. Для сборки защитного действия MSI нужен 64-битный компилятор .NET Framework `C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe`. MSI предлагает новый конечный каталог под существующим защищённым родителем либо пустой защищённый каталог внутри 64-битного `Program Files`, рано отклоняет небезопасные права существующих родителей и создаёт `state` внутри него. Только для новой регистрации администратор запускает в повышенном PowerShell `& '<выбранный каталог>\managed-agent.exe' setup`. При [обслуживании установки 0.1.10 на ПК с BGL-003](../../docs/windows-agent-0.1.10-transition.md) повторная регистрация запрещена.

Проверенные три DEB, общий RPM и MSI перенести в `dist/managed-agent/`.
Сохранить прежние пакеты и `SHA256SUMS-0.1.10.txt` для возврата и контрольных
сценариев. В `SHA256SUMS-0.1.11.txt` для каждого из пяти файлов записать
SHA-256 в нижнем регистре, два пробела и точное имя. Синхронизировать каталог
`frontend/src/features/agents/managedPackages.ts`, затем из корня выполнить
`python -B scripts/check_managed_packages.py`. Проверка сравнит пять реальных
файлов и манифест со списком загрузок. Каталог `dist/` не хранится в Git.
Текущий контракт и ограничения установки — в `docs/managed-agent-install.md`
и `docs/managed-agent-contract.md`; результаты принятой TASK-51 закреплены
в `harness/branches/branch1/plan1.md`. Выпуск 0.1.8 включает диагностику пробы и порядковый номер записи в `delivery_id`. Выпуск 0.1.7 переносит настройку адреса/CA/кода на хост, меняет рабочие идентичности процессов на `root`/`LocalSystem` и сохраняет всю новую Windows-установку в выбранном каталоге. Выпуск 0.1.6 добавляет служебные
координаты Tail и снимок исходной части для TASK-54; выпуск 0.1.5 включает
HTTPS-путь TASK-52 и исправляет освобождение Windows cursor DB после разовой пробы Tail;
файлы 0.1.2 и 0.1.3 сохраняются отдельно для проверки обновления.

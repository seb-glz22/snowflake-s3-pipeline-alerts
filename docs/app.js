/* ==========================================================================
   Puerto Logístico en la Nube — Exploratory Cause-and-Effect Interactions
   Zero external dependencies · Works identically on file:// and GitHub Pages
   ========================================================================== */

(() => {
  "use strict";

  /* ------------------------------------------------------------------------
     1. IAM CUSTOMS GATE SIMULATOR
     ------------------------------------------------------------------------ */
  const permState = { list: true, get: true, put: true, delete: true };
  let archMode = "taller"; // "taller" | "prod"

  const modeBtnTaller = document.getElementById("mode-taller");
  const modeBtnProd = document.getElementById("mode-prod");
  const modeBanner = document.getElementById("iam-mode-banner");
  const permButtons = Array.from(document.querySelectorAll(".perm-toggle"));
  const iamResultsEl = document.getElementById("iam-results");

  const COMMAND_RULES = [
    {
      sql: "LIST @STG_S3_CITIES/input/",
      check: (p) => p.list,
      ok: "Pasa la aduana: AWS devuelve el inventario de cities.parquet y country_annotation.parquet dentro del prefijo permitido.",
      fail: "Access Denied: falta s3:ListBucket (y s3:GetBucketLocation) en la Regla 1 sobre arn:aws:s3:::<bucket> sin /*."
    },
    {
      sql: "COPY INTO CITIES FROM @STG_S3_CITIES/input/cities.parquet",
      check: (p) => p.list && p.get,
      ok: "Pasa la aduana: Snowflake descubre el archivo y lee sus bytes Parquet para cargar las 148,061 filas.",
      fail: (p) =>
        !p.get
          ? "Access Denied: falta s3:GetObject en la Regla 2 (.../cities-workshop/*) para abrir los bytes del archivo."
          : "Access Denied: sin s3:ListBucket Snowflake no puede resolver las rutas antes de leer."
    },
    {
      sql: "COPY INTO @STG_S3_CITIES/exports/cities_es.parquet FROM (...)",
      check: (p) => p.put,
      ok: "Pasa la aduana: Snowflake escribe el archivo Parquet exportado directamente en cities-workshop/exports/.",
      fail: "Access Denied: tu política solo permite leer. Falta s3:PutObject en la Regla 2 para escribir resultados hacia S3."
    },
    {
      sql: "COPY INTO @STG_S3_CITIES/exports/cities_es.parquet ... OVERWRITE = TRUE",
      check: (p) => p.put && p.delete,
      ok: "Pasa la aduana: al re-ejecutar el taller, Snowflake sustituye el archivo anterior sin errores de colisión.",
      fail: (p) =>
        !p.delete
          ? "Access Denied al sobrescribir: OVERWRITE = TRUE necesita s3:DeleteObject además de s3:PutObject."
          : "Access Denied: falta s3:PutObject para crear el archivo de salida en S3."
    }
  ];

  function renderIam() {
    if (!iamResultsEl) return;
    iamResultsEl.innerHTML = "";

    COMMAND_RULES.forEach((rule) => {
      const ok = rule.check(permState);
      const row = document.createElement("div");
      row.className = "cmd-row " + (ok ? "pass" : "fail");

      const top = document.createElement("div");
      top.className = "cmd-top";

      const sqlEl = document.createElement("span");
      sqlEl.className = "cmd-sql";
      sqlEl.textContent = rule.sql;

      const verdictEl = document.createElement("span");
      verdictEl.className = "cmd-verdict";
      verdictEl.textContent = ok ? "AUTORIZADO" : "BLOQUEADO";

      top.appendChild(sqlEl);
      top.appendChild(verdictEl);

      const whyEl = document.createElement("div");
      whyEl.className = "cmd-why";
      whyEl.textContent = ok
        ? rule.ok
        : typeof rule.fail === "function"
          ? rule.fail(permState)
          : rule.fail;

      row.appendChild(top);
      row.appendChild(whyEl);
      iamResultsEl.appendChild(row);
    });
  }

  function updateModeBanner() {
    if (!modeBanner) return;
    if (archMode === "taller") {
      modeBanner.className = "mode-banner";
      modeBanner.innerHTML =
        "<strong>Atajo de taller activo:</strong> 1 usuario IAM con <code>pol-s3-snowflake-rw.json</code> y claves temporales alimenta un único Stage (<code>@STG_S3_CITIES</code>) para leer <code>input/</code> y escribir <code>exports/</code>.";
    } else {
      modeBanner.className = "mode-banner is-prod";
      modeBanner.innerHTML =
        "<strong>Estándar de producción:</strong> se eliminan las claves estáticas usando <code>STORAGE INTEGRATION</code> + <strong>IAM Role</strong> (con <code>sts:ExternalId</code>) y se dividen dos Stages bajo mínimo privilegio: <code>STG_INGEST_RO</code> (solo List/Get en <code>input/*</code>) y <code>STG_EXPORT_RW</code> (Put/Delete solo en <code>exports/*</code>).";
    }
  }

  permButtons.forEach((btn) => {
    btn.addEventListener("click", () => {
      const key = btn.dataset.perm;
      permState[key] = !permState[key];
      btn.setAttribute("aria-pressed", String(permState[key]));
      const pill = btn.querySelector(".pill-state");
      if (pill) {
        pill.textContent = permState[key] ? "ALLOW" : "DENY";
        pill.className = "pill-state " + (permState[key] ? "pill-on" : "pill-off");
      }
      renderIam();
    });
  });

  if (modeBtnTaller && modeBtnProd) {
    modeBtnTaller.addEventListener("click", () => {
      archMode = "taller";
      modeBtnTaller.setAttribute("aria-pressed", "true");
      modeBtnProd.setAttribute("aria-pressed", "false");
      updateModeBanner();
    });
    modeBtnProd.addEventListener("click", () => {
      archMode = "prod";
      modeBtnTaller.setAttribute("aria-pressed", "false");
      modeBtnProd.setAttribute("aria-pressed", "true");
      updateModeBanner();
    });
  }

  renderIam();
  updateModeBanner();

  /* ------------------------------------------------------------------------
     2. FOUR AUTOMATION GEARS INSPECTOR
     ------------------------------------------------------------------------ */
  const GEARS = {
    pipe: {
      title: "Snowpipe — Buzón con sensor automático",
      badge: "PIPE_CITIES_PARQUET",
      what: "Servicio serverless de Snowflake que vigila una carpeta en S3 e ingesta automáticamente cada nuevo archivo Parquet en la tabla CITIES sin que enciendas tu Virtual Warehouse.",
      how: "Se crea una sola vez con CREATE PIPE ... AUTO_INGEST = TRUE envolviendo un COPY INTO. Luego se pega su canal SQS (notification_channel de DESC PIPE) en los Event Notifications del bucket S3.",
      needs: "Un External Stage (@STG_S3_CITIES), un File Format (FF_PARQUET) y permiso de lectura en S3. Para auto-disparo real requiere configurar el evento de S3.",
      delivers: "Filas nuevas llegando a CITIES en segundos y trazabilidad inmediata en INFORMATION_SCHEMA.COPY_HISTORY. NO lo uses para exportar hacia S3 ni para transformaciones complejas."
    },
    stream: {
      title: "Stream (CDC) — Marcapáginas de cambios nuevos",
      badge: "STREAM_CITIES_NEW",
      what: "Un puntero (offset) colocado sobre CITIES con APPEND_ONLY = TRUE que recuerda exactamente qué filas nuevas entraron desde la última lectura, sin duplicar la tabla.",
      how: "Se consulta como si fuera una tabla (SELECT ... FROM STREAM_CITIES_NEW) dentro de un INSERT o MERGE. Al terminar esa transacción DML, el marcapáginas avanza automáticamente a cero.",
      needs: "Una tabla origen vigilada (CITIES). Para saber si tiene trabajo pendiente sin leer filas, se pregunta con SYSTEM$STREAM_HAS_DATA('STREAM_CITIES_NEW').",
      delivers: "Procesamiento incremental limpio y barato. Trampa que evitar: si tu Task lee la tabla CITIES en lugar del Stream, el marcapáginas nunca avanza y queda siempre en TRUE."
    },
    task: {
      title: "Task — Despertador SQL programable o reactivo",
      badge: "TASK_REFRESH_CITIES_ES",
      what: "Planificador nativo de Snowflake que ejecuta una sentencia SQL o un Procedure automáticamente por reloj (SCHEDULE) o solo cuando un Stream tiene datos nuevos (WHEN SYSTEM$STREAM_HAS_DATA).",
      how: "Nace siempre en estado SUSPENDED para proteger tus créditos. Puedes lanzarla manualmente con EXECUTE TASK o activarla con ALTER TASK ... RESUME (y pausarla con SUSPEND al terminar).",
      needs: "Un Virtual Warehouse (COMPUTE_WH), privilegio EXECUTE TASK y una condición o horario claros.",
      delivers: "Mantenimiento automático de tablas derivadas como T_CITIES_ES y registro auditable en INFORMATION_SCHEMA.TASK_HISTORY. Nunca la dejes en RESUME sin motivo en cuentas académicas."
    },
    proc: {
      title: "Stored Procedure — Receta parametrizable con paracaídas",
      badge: "SP_EXPORT_CITIES_TO_S3",
      what: "Bloque de Snowflake SQL Scripting que acepta parámetros (tabla origen, código de país y archivo destino) para repetir exportaciones limpias hacia S3 con control de errores.",
      how: "Se invoca con CALL SP_EXPORT_CITIES_TO_S3('CITIES', 'CO', 'cities_co.parquet'), ya sea desde Snowsight, desde una Task o desde un agente.",
      needs: "Parámetros de entrada, Stage R/W activo (@STG_S3_CITIES) y la tabla PIPELINE_ERROR_LOG lista para registrar excepciones.",
      delivers: "Un archivo Parquet limpio en S3 y una caja negra en bloque EXCEPTION WHEN OTHER: si algo falla, graba SQLCODE/SQLERRM en PIPELINE_ERROR_LOG y lanza RAISE para que la Torre de Alertas envíe el correo."
    }
  };

  const gearButtons = Array.from(document.querySelectorAll(".gear-btn"));
  const gearPanel = document.getElementById("gear-panel");

  function renderGear(key) {
    const g = GEARS[key];
    if (!g || !gearPanel) return;

    gearButtons.forEach((b) => {
      b.setAttribute("aria-selected", String(b.dataset.gear === key));
    });

    gearPanel.innerHTML = `
      <div class="gear-inspector-head">
        <h3>${g.title}</h3>
        <span class="gear-badge">${g.badge}</span>
      </div>
      <div class="four-questions">
        <div class="q-block">
          <h4>Qué es</h4>
          <p>${g.what}</p>
        </div>
        <div class="q-block">
          <h4>Cómo se utiliza</h4>
          <p>${g.how}</p>
        </div>
        <div class="q-block">
          <h4>Qué necesita</h4>
          <p>${g.needs}</p>
        </div>
        <div class="q-block caution">
          <h4>Qué entrega y cuándo NO usarlo</h4>
          <p>${g.delivers}</p>
        </div>
      </div>
    `;
  }

  gearButtons.forEach((btn) => {
    btn.addEventListener("click", () => renderGear(btn.dataset.gear));
  });

  renderGear("pipe");

  /* ------------------------------------------------------------------------
     3. ALERT TOWER CAUSE-AND-EFFECT SIMULATOR (NO SCORING / NO EXAM)
     ------------------------------------------------------------------------ */
  const SCENARIOS = {
    ok: {
      activeNode: null,
      viewCount: "0 filas",
      alertState: "EN REPOSO",
      caption: "Sin fallos recientes: IF (EXISTS (SELECT 1 FROM V_PIPELINE_FAILURES)) es FALSE y no se dispara correo.",
      badgeText: "SIN CORREO",
      badgeClass: "silent",
      subject: "(No se dispara envío)",
      body: "CALL SP_EXPORT_CITIES_TO_S3('CITIES', 'CO', 'cities_co.parquet');\n\nResultado: OK: exportado cities_co.parquet (CO) a @STG_S3_CITIES/exports/\nV_PIPELINE_FAILURES: 0 filas pendientes.\n\nLa alerta comprueba la vista y vuelve a reposo sin molestar tu bandeja.",
      foot: "Estado anti-spam: 0 alertas enviadas · Warehouse listo para SUSPEND."
    },
    proc: {
      activeNode: "proc",
      viewCount: "1 fallo",
      alertState: "EMAIL ENVIADO",
      caption: "EXCEPTION WHEN OTHER registra el fallo en PIPELINE_ERROR_LOG y ALERT_PIPELINE_FAILURES envía el correo.",
      badgeText: "CORREO ENVIADO",
      badgeClass: "sent",
      subject: "[SNOWFLAKE ALERTA] Fallo detectado en pipeline CITIES",
      body: "Se detectaron los siguientes fallos recientes:\n\n[PROCEDURE] SP_EXPORT_CITIES_TO_S3 (2026-12-28 14:15:02):\nSQLCODE=2003 | SQL compilation error: Object 'TABLA_QUE_NO_EXISTE' does not exist or not authorized.",
      foot: "Seguro anti-spam ejecutado tras el envío: UPDATE PIPELINE_ERROR_LOG SET notified = TRUE."
    },
    task: {
      activeNode: "task",
      viewCount: "1 fallo",
      alertState: "EMAIL ENVIADO",
      caption: "INFORMATION_SCHEMA.TASK_HISTORY expone STATE = 'FAILED' al instante (~0 s de latencia).",
      badgeText: "CORREO ENVIADO",
      badgeClass: "sent",
      subject: "[SNOWFLAKE ALERTA] Fallo detectado en pipeline CITIES",
      body: "Se detectaron los siguientes fallos recientes:\n\n[TASK] TASK_DEMO_FAIL (2026-12-28 14:18:10):\nDivision by zero (error provocado en la Prueba 3 de 05_pruebas_verificacion.sql).",
      foot: "Detectado en la ventana de 15 minutos sin depender del retraso de ACCOUNT_USAGE."
    },
    pipe: {
      activeNode: "pipe",
      viewCount: "1 fallo",
      alertState: "EMAIL ENVIADO",
      caption: "INFORMATION_SCHEMA.COPY_HISTORY detecta STATUS = 'LOAD_FAILED' en la ingesta de Snowpipe.",
      badgeText: "CORREO ENVIADO",
      badgeClass: "sent",
      subject: "[SNOWFLAKE ALERTA] Fallo detectado en pipeline CITIES",
      body: "Se detectaron los siguientes fallos recientes:\n\n[PIPE] PIPE_CITIES_PARQUET (2026-12-28 14:22:41):\nParquet file 'input/lote_corrupto.parquet' failed to load: schema mismatch on column LATITUDE.",
      foot: "Si ocurren fallos de Pipe, Task y Procedure a la vez, LISTAGG los agrupa en un solo correo ordenado."
    }
  };

  const scenarioBtns = Array.from(document.querySelectorAll(".scenario-btn"));

  function setNodeStyle(id, active) {
    const el = document.getElementById(id);
    if (!el) return;
    el.setAttribute("fill", active ? "#FEF2F2" : "#FFFFFF");
    el.setAttribute("stroke", active ? "#D92D20" : "#94A3B8");
    el.setAttribute("stroke-width", active ? "2.4" : "1.8");
  }

  function setLineStyle(id, active) {
    const el = document.getElementById(id);
    if (!el) return;
    el.setAttribute("stroke", active ? "#D92D20" : "#94A3B8");
    el.setAttribute("stroke-width", active ? "2.6" : "2");
    el.setAttribute("marker-end", active ? "url(#aRed)" : "url(#aMute)");
  }

  function renderScenario(key) {
    const s = SCENARIOS[key];
    if (!s) return;

    scenarioBtns.forEach((b) => {
      b.setAttribute("aria-pressed", String(b.dataset.scenario === key));
    });

    const isFault = s.activeNode !== null;
    ["task", "pipe", "proc"].forEach((n) => {
      const hit = s.activeNode === n;
      setNodeStyle("node-" + n, hit);
      setLineStyle("line-" + n, hit);
    });

    setNodeStyle("node-view", isFault);
    setNodeStyle("node-alert", isFault);
    setLineStyle("line-alert", isFault);

    const viewCount = document.getElementById("view-count");
    const alertState = document.getElementById("alert-state");
    const caption = document.getElementById("svg-caption");
    const badge = document.getElementById("email-badge");
    const subject = document.getElementById("email-subject");
    const body = document.getElementById("email-body");
    const foot = document.getElementById("email-foot");

    if (viewCount) {
      viewCount.textContent = s.viewCount;
      viewCount.setAttribute("fill", isFault ? "#991B1B" : "#065F46");
    }
    if (alertState) {
      alertState.textContent = s.alertState;
      alertState.setAttribute("fill", isFault ? "#991B1B" : "#065F46");
    }
    if (caption) caption.textContent = s.caption;
    if (badge) {
      badge.textContent = s.badgeText;
      badge.className = "email-status " + s.badgeClass;
    }
    if (subject) subject.textContent = s.subject;
    if (body) body.textContent = s.body;
    if (foot) foot.textContent = s.foot;
  }

  scenarioBtns.forEach((btn) => {
    btn.addEventListener("click", () => renderScenario(btn.dataset.scenario));
  });

  renderScenario("ok");
})();

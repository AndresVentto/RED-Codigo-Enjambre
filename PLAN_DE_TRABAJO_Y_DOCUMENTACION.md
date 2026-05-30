# 🌐 RED - Sistema de Procesamiento Distribuido de Imágenes
## Proyecto Final - Equipo: Código Enjambre
### Participantes: Andrés Vento (C.I. 30.468.066) | Lucia Spina (C.I. 30.871.648)

---

## 📋 ÍNDICE DE CONTENIDOS
1. [Descripción General](#descripción-general)
2. [Arquitectura del Sistema](#arquitectura-del-sistema)
3. [Componentes Principales](#componentes-principales)
4. [Flujo de Operación](#flujo-de-operación)
5. [Detalles de Funcionamiento Correcto](#detalles-de-funcionamiento-correcto)
6. [Problemas Potenciales](#problemas-potenciales)
7. [Sugerencias de Optimización](#sugerencias-de-optimización)
8. [Plan de Implementación](#plan-de-implementación)

---

## 📖 DESCRIPCIÓN GENERAL

### ¿QUÉ HACE ESTE SOFTWARE?

El sistema RED es una **plataforma de procesamiento distribuido de imágenes** que implementa un modelo **cliente-servidor** para el procesamiento paralelo de bloques de imágenes. El proyecto fue desarrollado para demostrar conceptos de:

- ✅ Computación distribuida
- ✅ Comunicación TCP/IP entre múltiples clientes
- ✅ Procesamiento paralelo de datos
- ✅ Autenticación y validación de equipos
- ✅ Manejo de bases de datos SQLite para logging
- ✅ Interfaz gráfica interactiva (GUI)
- ✅ Algoritmos de procesamiento de imágenes (transformaciones de bits)
- ✅ Gestión de colas de trabajo

### OBJETIVO PRINCIPAL

Distribuir el procesamiento de una imagen grande dividiéndola en bloques, asignando estos bloques a múltiples **workers (nodos de trabajo)** que procesan en paralelo, aplican algoritmos de transformación y devuelven resultados verificados.

### CASO DE USO

Imagina que tienes una imagen de 4000x4000 píxeles. En lugar de procesarla en una sola máquina (lento), el servidor la divide en 100 bloques de 400x400 píxeles cada uno. Envía estos bloques a 10 máquinas diferentes (workers). Cada máquina procesa su bloque en paralelo, lo que es **10 veces más rápido**.

---

## 🏗️ ARQUITECTURA DEL SISTEMA

### DIAGRAMA DE ARQUITECTURA

```
┌─────────────────────────────────────────────────────────────────┐
│                     SERVIDOR CENTRAL (server.py)                 │
│                                                                   │
│  ┌──────────────────────┐  ┌──────────────────────┐             │
│  │  Socket TCP/IP       │  │  Cola de Bloques     │             │
│  │  (Puerto 65432)      │  │  (image_blocks)      │             │
│  └──────────────────────┘  └──────────────────────┘             │
│                                                                   │
│  ┌──────────────────────┐  ┌──────────────────────┐             │
│  │  BD SQLite           │  │  GUI Tkinter         │             │
│  │  (logs, métricas)    │  │  (monitoreo)         │             │
│  └──────────────────────┘  └──────────────────────┘             │
│                                                                   │
│  ┌─────────────────────────────────────────────┐                │
│  │  Gestión de Conexiones (Dictionary clients) │                │
│  └─────────────────────────────────────────────┘                │
└─────────────────────────────────────────────────────────────────┘
                              ▲  ▲  ▲
                    ┌─────────┘  │  └─────────┐
                    │            │            │
          (TCP/IP Sockets)  (TCP/IP Sockets) (TCP/IP Sockets)
                    │            │            │
        ┌───────────▼──┐  ┌──────▼──────┐  ┌─▼────────────┐
        │  WORKER 1    │  │  WORKER 2   │  │  WORKER N    │
        │ (worker.py)  │  │ (worker.py) │  │ (worker.py)  │
        │              │  │             │  │              │
        │ ┌──────────┐ │  │ ┌─────────┐ │  │ ┌──────────┐ │
        │ │GUI Tkint │ │  │ │GUI Tknt │ │  │ │GUI Tkint │ │
        │ └──────────┘ │  │ └─────────┘ │  │ └──────────┘ │
        │              │  │             │  │              │
        │ Procesador   │  │ Procesador  │  │ Procesador   │
        │ de Bloques   │  │ de Bloques  │  │ de Bloques   │
        └──────────────┘  └─────────────┘  └──────────────┘
```

### MODELO DE COMUNICACIÓN

```
WORKER                              SERVIDOR
  │                                    │
  ├─────── CONNECT ────────────────────>
  │                                    │
  ├─────── LOGIN (hash MD5) ─────────>
  │                                    ├── Valida autenticación
  │                                    │
  <──── LOGIN_ACK (client_id) ────────┤
  │                                    │
  ├─────── READY_FOR_WORK ───────────>
  │                                    ├── Busca bloque en cola
  │                                    │
  <──── ASSIGN_BLOCK (datos base64) ──┤
  │                                    │
  ├── Procesa bloque ──┐               │
  │ (Algoritmo de bits)│               │
  │ Calcula hash       │               │
  └────────────────────┤               │
  │                    │               │
  ├─ SUBMIT_RESULT ───>│               │
  │ (bloque procesado) │               │
  │ (hash)             │               │
  │                    ├── Verifica    │
  │                    │   resultado   │
  │                    │   Almacena    │
  │                    │               │
  <──── ACK ──────────┤               │
  │                                    │
  └─────────── READY_FOR_WORK ──────>
              (Ciclo se repite)
```

---

## 🔧 COMPONENTES PRINCIPALES

### 1. **SERVER.PY** - Servidor Central

#### FUNCIONALIDADES:
```python
┌─ start_server()
│  └─ Inicia socket TCP en puerto 65432
│  └─ Escucha conexiones de workers
│  └─ Crea thread para cada conexión
│
├─ handle_client_connection(client_sock, client_addr)
│  └─ Gestiona la vida útil de cada conexión
│  └─ Lee mensajes JSON del cliente
│  └─ Procesa autenticación
│  └─ Asigna bloques de trabajo
│  └─ Recibe y valida resultados
│
├─ handle_client_message(message, client_sock, ...)
│  └─ Distribuidor central de mensajes
│  └─ Responde según tipo de mensaje (login, ready, submit)
│
├─ authenticate_team(correo, cedula_i, cedula_ii, hash_provided)
│  └─ Valida credenciales del equipo contra data_teams.csv
│  └─ Compara hash MD5 para seguridad
│
├─ distribute_blocks_to_workers()
│  └─ Algoritmo de asignación de bloques
│  └─ Usa load balancing si hay workers disponibles
│  └─ Previene deadlocks
│
└─ insert_log(event_type, worker_id, ip, username, ...)
   └─ Registra eventos en BD (worker_logs, connection_events)
   └─ Almacena métricas de rendimiento
```

#### PUERTOS Y CONFIGURACIÓN:
- **Puerto**: 65432 (TCP/IP)
- **Host**: Configurable (por defecto localhost o 192.168.56.1)
- **Buffer**: 8192 bytes
- **Formato de mensajes**: JSON + delimitador \n

#### TABLAS DE BASE DE DATOS:
1. **worker_logs** - Eventos de workers, bloques procesados, métricas
2. **worker_metrics** - Tiempos de procesamiento, tamaños de datos
3. **connection_events** - Conexiones, desconexiones, errores

---

### 2. **WORKER.PY** - Nodo de Procesamiento

#### FUNCIONALIDADES:
```python
┌─ WorkerNodeGUI.__init__()
│  └─ Inicializa interfaz Tkinter
│  └─ Configura colores y themes
│  └─ Prepara entrada de credenciales
│
├─ connect_to_server()
│  └─ Conecta socket al servidor
│  └─ Envía LOGIN con hash MD5
│  └─ Recibe client_id del servidor
│
├─ process_image_block(block_data)
│  └─ Aplica algoritmo de desplazamiento de bits
│  └─ Procesa cada canal RGB
│  └─ Calcula hash MD5 del resultado
│  └─ Retorna bloque procesado + hash
│
├─ reverse_bit_shift_algorithm(image_block)
│  └─ Para cada píxel en bloque:
│     └─ right_shift(valor, 1)
│     └─ bitwise_or con left_shift(valor, 7)
│  └─ Transforma los datos de píxeles
│
├─ sending_messages_worker()
│  └─ Hilo dedicado a comunicación con servidor
│  └─ Envía READY_FOR_WORK
│  └─ Espera ASSIGN_BLOCK
│  └─ Procesa y envía SUBMIT_RESULT
│  └─ Maneja desconexiones gracefully
│
└─ update_gui()
   └─ Actualiza interfaz en tiempo real
   └─ Muestra estado de conexión
   └─ Muestra bloques procesados
   └─ Muestra velocidad de procesamiento
```

#### ALGORITMO DE PROCESAMIENTO:
```
Entrada: Bloque de imagen 2D RGB (NxMx3)

Para cada canal RGB (0, 1, 2):
  Para cada píxel en el canal:
    1. valor_desplazado = valor >> 1        # Desplaza 1 bit a derecha
    2. valor_rotado = valor_desplazado | (valor << 7)  # OR con 7 bits izquierda
    3. Reemplaza píxel con valor_rotado

Salida: Bloque transformado + hash MD5

Propósito: Demostración de transformación de datos
Reversibilidad: El algoritmo NO es reversible (pérdida de información)
```

#### ESTRUCTURA DE MENSAJES JSON:

**LOGIN:**
```json
{
  "type": "login",
  "payload": {
    "correo": "email@example.com",
    "cedula_i": "30468066",
    "cedula_ii": "30871648",
    "team_name": "Código Enjambre",
    "hash_md5": "2fbdb2fee426470ed6cd336eb5212d28"
  }
}
```

**READY FOR WORK:**
```json
{
  "type": "ready",
  "payload": {
    "client_id": "worker_001",
    "timestamp": "2024-05-29 10:30:45"
  }
}
```

**SUBMIT RESULT:**
```json
{
  "type": "submit",
  "payload": {
    "client_id": "worker_001",
    "block_id": "block_001",
    "block_data_base64": "iVBORw0KGgo...",
    "hash_original": "abc123def456",
    "hash_processed": "xyz789uvw456",
    "processing_time": 0.234
  }
}
```

---

### 3. **DATA_TEAMS.CSV** - Base de Datos de Equipos

#### ESTRUCTURA:
```
email, nombre_equipo, cedula_1, participante_1, cedula_2, participante_2, hash_md5
```

#### PROPÓSITO:
- ✅ Almacena credenciales de equipos autorizados
- ✅ Valida identidad de workers
- ✅ Previene conexiones no autorizadas
- ✅ Proporciona trazabilidad (auditoría)

#### SEGURIDAD:
El hash MD5 = MD5(email + cedula_1 + cedula_2)
- Se calcula en el worker
- Se compara en el servidor
- Evita transmisión de credenciales en texto plano

---

### 4. **BASE DE DATOS SQLITE**

#### LOGS_RED.DB (Debug interno):
```sql
ia_debug_logs:
  - id, timestamp, source_file, function_name, line_number, log_level, message
```

#### LOGS_WORKERS.DB (Métricas de rendimiento):
```sql
worker_logs:
  - id, timestamp, worker_id, event_type, message, details, block_id, 
    processing_time, data_size, hash_original, hash_processed, status, error_message

worker_metrics:
  - id, timestamp, worker_id, block_id, start_time, end_time, processing_time,
    data_size_bytes, hash_verification_time, network_send_time

connection_events:
  - id, timestamp, worker_id, event_type, server_ip, server_port, team_name,
    username, status, error_message
```

---

## 🔄 FLUJO DE OPERACIÓN

### FASE 1: INICIALIZACIÓN DEL SERVIDOR

```
1. Ejecutar: python server.py
2. Se inicializa BD (logs_workers.db, logs_red.db)
3. Socket TCP se vincula a 192.168.56.1:65432
4. GUI Tkinter se muestra con botones:
   ┌─────────────────────────┐
   │  INICIAR SERVIDOR       │
   │  CARGAR IMAGEN          │
   │  PROCESAR IMAGEN        │
   │  DETENER SERVIDOR       │
   └─────────────────────────┘
5. Servidor espera conexiones de workers
```

### FASE 2: CARGA Y PROCESAMIENTO DE IMAGEN

```
1. Usuario hace clic en "CARGAR IMAGEN"
   └─ Se abre diálogo de selección de archivo
   └─ Imagen se carga en memoria (PIL/numpy)
   
2. Usuario hace clic en "PROCESAR IMAGEN"
   └─ Servidor divide la imagen en bloques (ej: 16x16 píxeles)
   └─ Bloques se almacenan en lista: image_blocks = [...]
   └─ Cada bloque obtiene:
      ├─ block_id único
      ├─ data (numpy array)
      ├─ status = 'pending'
      └─ timestamp
   
3. Servidor espera conexiones de workers
   └─ Cola: image_blocks se distribuye
```

### FASE 3: CONEXIÓN DE UN WORKER

```
1. Ejecutar en otra máquina: python worker.py
   └─ Se muestra GUI de login
   └─ Usuario ingresa email, cédulas, selecciona equipo
   
2. Usuario hace clic en "CONECTAR"
   └─ Worker conecta a socket del servidor (IP:puerto)
   └─ Envía mensaje LOGIN con hash MD5
   
3. Servidor recibe LOGIN
   └─ Valida hash contra data_teams.csv
   └─ Si es correcto: asigna client_id único
   └─ Responde: LOGIN_ACK + client_id
   
4. Worker recibe LOGIN_ACK
   └─ Almacena client_id
   └─ Cambia UI a "Conectado"
   └─ Inicia hilo de comunicación
```

### FASE 4: ASIGNACIÓN Y PROCESAMIENTO DE BLOQUES

```
1. Worker envía: READY_FOR_WORK
   
2. Servidor recibe READY_FOR_WORK
   └─ Busca bloque con status='pending' en image_blocks
   └─ Asigna bloque al worker:
      ├─ block['status'] = 'processing'
      ├─ block['assigned_worker'] = client_id
      └─ block['assignment_time'] = timestamp
   └─ Codifica bloque a base64 (para transmisión segura)
   └─ Envía: ASSIGN_BLOCK + datos_base64
   
3. Worker recibe ASSIGN_BLOCK
   └─ Decodifica base64 a numpy array
   └─ Calcula hash MD5 ANTES del procesamiento
   └─ Ejecuta: reverse_bit_shift_algorithm()
   └─ Calcula hash MD5 DESPUÉS del procesamiento
   └─ Codifica resultado a base64
   └─ Envía: SUBMIT_RESULT + hash_original + hash_procesado
   
4. Servidor recibe SUBMIT_RESULT
   └─ Decodifica base64
   └─ Verifica hash (si hash_original coincide con esperado)
   └─ Almacena resultado
   └─ Actualiza block['status'] = 'completed'
   └─ Registra en BD:
      ├─ Tiempo de procesamiento
      ├─ Tamaño de datos
      ├─ Hashes
      └─ Errores si los hay
   └─ Envía: ACK al worker
   
5. Ciclo se repite hasta que todos los bloques estén completados
```

### FASE 5: FINALIZACIÓN

```
1. Servidor recibe mensaje READY pero no hay más bloques
   └─ Espera timeout o envía: NO_MORE_BLOCKS
   
2. Worker espera pero no recibe ASSIGN_BLOCK
   └─ Intenta reconectar o cierra sesión
   
3. Usuario hace clic en "DETENER SERVIDOR"
   └─ Servidor envía SERVER_SHUTDOWN a todos los clientes
   └─ Cierra conexiones activas
   └─ Genera reporte de métricas
   └─ Guarda imagen final (si existe)
```

---

## ✅ DETALLES DE FUNCIONAMIENTO CORRECTO

### REQUISITOS DE RED

1. **Conectividad TCP/IP**
   - ✅ Servidor y workers deben estar en la misma red
   - ✅ O usar acceso remoto (SSH túneles, VPN, etc.)
   - ✅ Puerto 65432 debe estar abierto (no bloqueado por firewall)

2. **Sincronización de Tiempo**
   - ✅ Relojes del servidor y workers deben estar sincronizados
   - ✅ Para timestamps precisos en logs y métricas

3. **Resolución de Nombres**
   - ✅ Configurar IP del servidor correctamente en worker.py
   - ✅ Por defecto: 192.168.56.1 (puede cambiar)

### CONFIGURACIÓN INICIAL

#### En server.py, verificar:
```python
HOST = '192.168.56.1'  # IP del servidor
PORT = 65432            # Puerto TCP
BUFFER_SIZE = 8192      # Tamaño de buffer
```

#### En worker.py, verificar:
```python
DEFAULT_SERVER_HOST = '192.168.56.1'  # Mismo IP del servidor
SERVER_PORT = 65432                    # Mismo puerto
BUFFER_SIZE = 8192
```

#### En data_teams.csv:
```
- Cada equipo debe tener un hash MD5 precalculado
- Hash = MD5(email + cedula_i + cedula_ii)
- Si no coincide, el login fallará
```

### PREPARACIÓN DE IMAGEN

1. **Formato soportado**: JPG, PNG, BMP, etc. (cualquiera que PIL pueda abrir)
2. **Tamaño recomendado**: 
   - Mínimo: 64x64 píxeles (4 bloques de 16x16)
   - Máximo: 10000x10000 píxeles (sin límite duro)
   - Óptimo: 2048x2048 a 4096x4096 píxeles
3. **Resolución**: RGB o escala de grises (la imagen se convierte a RGB internamente)

### INICIO DE SESIÓN (LOGIN)

Para que el login funcione correctamente:

1. Email debe coincidir exactamente con data_teams.csv
2. Cédulas deben ser numéricas y válidas
3. Hash MD5 se calcula automáticamente en el worker
4. Servidor compara el hash contra data_teams.csv

**Ejemplo de hash correcto para "Código Enjambre":**
```
Email: andresvento2004@gmail.com
Cédula 1: 30468066
Cédula 2: 30871648
Hash esperado: 2fbdb2fee426470ed6cd336eb5212d28
```

### MONITOREO EN TIEMPO REAL

#### GUI del Servidor muestra:
- ✅ Número de workers conectados
- ✅ Bloques completados / Total de bloques
- ✅ Porcentaje de progreso
- ✅ Tiempo estimado de finalización
- ✅ Velocidad de procesamiento (bloques/segundo)

#### GUI del Worker muestra:
- ✅ Estado de conexión (conectado/desconectado)
- ✅ Bloque actual siendo procesado
- ✅ Porcentaje de progreso
- ✅ Bloques completados
- ✅ Tiempo de procesamiento promedio

### GESTIÓN DE ERRORES

#### Errores comunes y soluciones:

| Error | Causa | Solución |
|-------|-------|----------|
| `Connection refused` | Servidor no está escuchando | Iniciar servidor primero |
| `Invalid hash` | Datos de equipo incorrectos | Verificar email y cédulas |
| `Socket timeout` | Red lenta o desconexión | Aumentar timeout (socket.settimeout()) |
| `Block not found` | Worker solicita bloque inexistente | Error del servidor (reiniciar) |
| `Image size too large` | Imagen excede memoria disponible | Reducir tamaño de imagen |
| `Thread deadlock` | Sincronización incorrecta | Usar locks (threading.RLock()) |

---

## ⚠️ PROBLEMAS POTENCIALES

### 1. **SINCRONIZACIÓN Y RACE CONDITIONS**

**Problema:**
- Múltiples threads acceden simultáneamente a `image_blocks` y `clients`
- Sin protección, pueden ocurrir condiciones de carrera

**Síntoma:**
- Bloque se asigna a dos workers diferentes
- Datos corruptos o inconsistentes
- Crash del servidor

**Causa raíz:**
```python
# ❌ INCORRECTO - Sin lock
if image_blocks[i]['status'] == 'pending':
    image_blocks[i]['status'] = 'processing'  # ⬅️ Otro thread puede modificar aquí
```

**Solución actual:**
```python
# ✅ CORRECTO - Con lock
with data_lock:
    if image_blocks[i]['status'] == 'pending':
        image_blocks[i]['status'] = 'processing'
```

**Estado en código:** ✅ Parcialmente implementado (necesita verificación en todas las secciones)

---

### 2. **MANEJO DE CONEXIONES DESCONECTADAS**

**Problema:**
- Si un worker se desconecta, su bloque asignado queda "atrapado" en estado 'processing'
- Servidor nunca recibe el resultado
- Bloque se pierda

**Síntoma:**
- Progreso se detiene
- Algunos bloques nunca se procesan
- GUI congelada esperando resultado

**Solución actual:**
```python
# Timeout por asignación
if time.time() - block['assignment_time'] > TIMEOUT_REASSIGNMENT:
    block['status'] = 'pending'
    block.pop('assigned_worker', None)
```

**Mejora necesaria:** ⚠️ Timeout no está claramente implementado

---

### 3. **CORRUPCIÓN DE DATOS EN TRANSMISIÓN**

**Problema:**
- JSON incompleto recibido (buffer se divide en múltiples recv())
- Base64 corrompido durante transmisión
- Hash no coincide

**Síntoma:**
- Errores de decodificación JSON
- Bloque procesado rechazado por hash incorrecto
- Worker debe reintentar indefinidamente

**Solución actual:**
```python
# Buffer acumulativo
buffer = ""
while running:
    data = client_sock.recv(BUFFER_SIZE)
    buffer += data.decode('utf-8')
    while '\n' in buffer:
        msg_str, buffer = buffer.split('\n', 1)
```

**Estado:** ✅ Bien implementado

---

### 4. **CONSUMO EXCESIVO DE MEMORIA**

**Problema:**
- Imagen grande se carga completamente en RAM
- Bloques en base64 ocupan ~1.33x más memoria que original
- Para imagen 4000x4000 RGB: ~48MB original, ~64MB base64

**Síntoma:**
- Aplicación consume toda la memoria RAM
- Swapping a disco (muy lento)
- Sistema operativo mata el proceso

**Solución actual:** ❌ No hay limitación de tamaño de imagen

---

### 5. **BLOQUEO DE GUI (FREEZING)**

**Problema:**
- Operaciones de red (socket.recv) se ejecutan en thread principal
- GUI se congela durante recv()
- Usuario no puede interactuar

**Síntoma:**
- GUI no responde a clics
- Botones no funcionan
- Aplicación parece "muerta"

**Solución actual:**
```python
# ✅ Se usan threads separados
sending_messages_thread = threading.Thread(target=sending_messages_worker)
sending_messages_thread.daemon = True
sending_messages_thread.start()
```

**Estado:** ✅ Implementado correctamente

---

### 6. **PÉRDIDA DE LOGS Y MÉTRICAS**

**Problema:**
- SQLite no está configurado para sincronización (PRAGMA sync)
- Si hay crash, los últimos datos no se guardan
- Corrupción de BD

**Síntoma:**
- Información de procesamiento se pierde
- No hay auditoría de qué pasó

**Solución actual:** ⚠️ Configuración SQLite básica, sin journal WAL

---

## 🚀 SUGERENCIAS DE OPTIMIZACIÓN

### CATEGORÍA 1: RENDIMIENTO DE PROCESAMIENTO

#### 1.1 Paralelizar procesamiento dentro del worker
**Actual:** Un bloque se procesa secuencialmente (pixel por pixel)
**Mejora:** Usar NumPy vectorizado en lugar de loops Python

```python
# ❌ LENTO - Loop Python
def reverse_bit_shift_algorithm_slow(image_block):
    for i in range(image_block.shape[0]):
        for j in range(image_block.shape[1]):
            for c in range(3):
                value = image_block[i, j, c]
                shifted = value >> 1
                rotated = shifted | (value << 7)
                image_block[i, j, c] = rotated

# ✅ RÁPIDO - NumPy vectorizado (50-100x más rápido)
def reverse_bit_shift_algorithm_fast(image_block):
    block = image_block.astype(np.uint8)
    for channel in range(3):
        shifted = np.right_shift(block[:, :, channel], 1)
        rotated = np.bitwise_or(shifted, np.left_shift(block[:, :, channel], 7))
        block[:, :, channel] = rotated
    return block
```

**Impacto:** 📊 50-100x más rápido para bloques grandes
**Esfuerzo:** ⏱️ 5 minutos
**Prioridad:** 🔴 ALTA

---

#### 1.2 Usar multiprocessing en lugar de threading
**Actual:** Los threads en Python están limitados por GIL (Global Interpreter Lock)
**Mejora:** Usar multiprocessing.Pool para verdadero paralelismo

```python
# ❌ THREADING - Limitado por GIL, no verdadero paralelismo
threads = [threading.Thread(target=process_block, args=(b,)) for b in blocks]

# ✅ MULTIPROCESSING - Verdadero paralelismo en múltiples cores
from multiprocessing import Pool
with Pool(processes=4) as pool:
    results = pool.map(process_image_block, blocks)
```

**Impacto:** 📊 4x más rápido en máquinas con 4+ cores
**Esfuerzo:** ⏱️ 30 minutos
**Prioridad:** 🔴 ALTA
**Caveat:** Requiere serialización de datos entre procesos

---

#### 1.3 Caché de bloques compilados
**Actual:** Cada bloque se procesa sin caché
**Mejora:** Usar @lru_cache para evitar reprocesamiento

```python
from functools import lru_cache

@lru_cache(maxsize=128)
def process_image_block_cached(block_tuple):
    # Convierte tuple de vuelta a array
    block = np.array(block_tuple)
    return reverse_bit_shift_algorithm(block)
```

**Impacto:** 📊 90% más rápido si hay bloques repetidos
**Esfuerzo:** ⏱️ 10 minutos
**Prioridad:** 🟡 MEDIA

---

### CATEGORÍA 2: OPTIMIZACIÓN DE RED

#### 2.1 Compresión de datos transmitidos
**Actual:** Base64 sin compresión (~133% del tamaño original)
**Mejora:** Comprimir con zlib o lz4 antes de base64

```python
# ❌ ACTUAL - Sin compresión
block_b64 = base64.b64encode(block_data.tobytes())
# Tamaño: 100MB → 133MB

# ✅ MEJORADO - Con compresión
import zlib
block_compressed = zlib.compress(block_data.tobytes(), level=6)
block_b64 = base64.b64encode(block_compressed)
# Tamaño: 100MB → 20-30MB (7-8x más pequeño)
```

**Impacto:** 📊 70-80% menos ancho de banda
**Esfuerzo:** ⏱️ 20 minutos
**Prioridad:** 🔴 ALTA (si ancho de banda es limitado)

**Tiempo de transmisión:**
- 100Mbps con 100MB: 10 segundos sin compresión → 1-2 segundos con compresión

---

#### 2.2 Usar protocolo binario en lugar de JSON
**Actual:** JSON + base64 = ineficiente
**Mejora:** Usar struct o msgpack para serialización binaria

```python
# ❌ ACTUAL - JSON + Base64
# {"type": "assign", "payload": {"block_id": "...", "data": "iVBOR..."}}
# Tamaño: ~130MB para 100MB de imagen

# ✅ MEJORADO - Binario con msgpack
import msgpack
message = {
    'type': b'assign',
    'block_id': 1,
    'data': block_data.tobytes()  # Binario directo
}
packed = msgpack.packb(message)
# Tamaño: ~101MB (sin sobrecarga de base64)
```

**Impacto:** 📊 30% menos datos transmitidos
**Esfuerzo:** ⏱️ 60 minutos (requiere cambio en ambos lados)
**Prioridad:** 🟡 MEDIA

---

#### 2.3 Batch processing - Enviar múltiples bloques juntos
**Actual:** Un bloque por mensaje
**Mejora:** Agrupar bloques en lotes

```python
# ❌ ACTUAL - 1 bloque = 1 mensaje
ASSIGN_BLOCK 1
(respuesta)
ASSIGN_BLOCK 2
(respuesta)
Total: 2 viajes de ida y vuelta

# ✅ MEJORADO - Múltiples bloques en 1 mensaje
ASSIGN_BLOCKS [1, 2, 3, 4, 5]
(worker procesa todos)
SUBMIT_RESULTS [hash1, hash2, hash3, hash4, hash5]
Total: 1 viaje de ida y vuelta
```

**Impacto:** 📊 90% menos latencia de red
**Esfuerzo:** ⏱️ 45 minutos
**Prioridad:** 🟡 MEDIA

---

### CATEGORÍA 3: ESCALABILIDAD

#### 3.1 Pool de conexiones reutilizables
**Actual:** Nueva conexión socket por cada worker
**Mejora:** Reutilizar conexiones en pool

```python
from queue import Queue

class ConnectionPool:
    def __init__(self, host, port, pool_size=10):
        self.pool = Queue(maxsize=pool_size)
        self.host = host
        self.port = port
        
        for _ in range(pool_size):
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.connect((host, port))
            self.pool.put(sock)
    
    def acquire(self):
        return self.pool.get()
    
    def release(self, sock):
        self.pool.put(sock)
```

**Impacto:** 📊 50% menos overhead de conexión
**Esfuerzo:** ⏱️ 30 minutos
**Prioridad:** 🟡 MEDIA

---

#### 3.2 Load balancing mejorado
**Actual:** Servidor asigna bloques secuencialmente
**Mejora:** Usar algoritmo de Least Connected o Round Robin con pesos

```python
# ❌ ACTUAL - Asignación simple
def get_next_worker():
    return available_workers[0]  # Siempre el primero

# ✅ MEJORADO - Least Connected
def get_least_connected_worker():
    return min(available_workers, 
               key=lambda w: w['active_blocks_count'])

# ✅ MEJORADO - Con pesos (velocidad del worker)
def get_best_worker_weighted():
    # Considerar velocidad de procesamiento del worker
    return max(available_workers,
               key=lambda w: w['speed'] / w['active_blocks_count'])
```

**Impacto:** 📊 30-40% menos tiempo total (si hay workers con diferente velocidad)
**Esfuerzo:** ⏱️ 20 minutos
**Prioridad:** 🟡 MEDIA

---

#### 3.3 Escalabilidad a 1000+ workers
**Actual:** Un socket por worker, puede saturar límite de archivos
**Mejora:** Usar async I/O (asyncio) o event loop (epoll/kqueue)

```python
# ❌ ACTUAL - Threading (1000 threads = 4GB RAM)
for _ in range(1000):
    thread = threading.Thread(...)
    thread.start()

# ✅ MEJORADO - asyncio (1000 conexiones = 200MB RAM)
import asyncio

async def handle_worker(reader, writer):
    while True:
        msg = await reader.readline()
        # procesar
        writer.write(response)
        await writer.drain()

async def main():
    server = await asyncio.start_server(handle_worker, HOST, PORT)
    await server.serve_forever()

asyncio.run(main())
```

**Impacto:** 📊 20x menos memoria para muchos workers
**Esfuerzo:** ⏱️ 2-3 horas
**Prioridad:** 🟢 BAJA (a menos que se esperen 1000+ workers)

---

### CATEGORÍA 4: CONFIABILIDAD

#### 4.1 Implementar timeout de reassignment
**Actual:** Bloques asignados pueden quedar "atrapados" indefinidamente
**Mejora:** Reassignar bloque si worker no responde

```python
# ✅ MEJORADO
BLOCK_TIMEOUT = 30  # segundos

def check_timeout_reassignment():
    current_time = time.time()
    for block in image_blocks:
        if block['status'] == 'processing':
            if current_time - block['assignment_time'] > BLOCK_TIMEOUT:
                log_message(f"Block {block['id']} timed out, reassigning...")
                block['status'] = 'pending'
                block.pop('assigned_worker', None)
                block.pop('assignment_time', None)
```

**Impacto:** 📊 0% bloques perdidos
**Esfuerzo:** ⏱️ 15 minutos
**Prioridad:** 🔴 ALTA

---

#### 4.2 Health check periódico
**Actual:** Servidor no sabe si worker está "vivo" entre mensajes
**Mejora:** Enviar ping periódicamente

```python
# Server
async def send_heartbeat():
    while True:
        await asyncio.sleep(10)
        for worker in active_workers:
            send_ping(worker)

# Worker
def on_ping_received():
    send_pong()
```

**Impacto:** 📊 Detección rápida de desconexiones (max 10s)
**Esfuerzo:** ⏱️ 15 minutos
**Prioridad:** 🟡 MEDIA

---

#### 4.3 Persistencia de estado (checkpoint)
**Actual:** Si servidor se reinicia, progreso se pierde
**Mejora:** Guardar estado de bloques periodicamente

```python
# Cada 10 bloques completados
def save_checkpoint():
    with open('checkpoint.json', 'w') as f:
        json.dump({
            'completed_blocks': [b for b in image_blocks if b['status'] == 'completed'],
            'timestamp': time.time()
        }, f)

# Al iniciar
def load_checkpoint():
    if os.path.exists('checkpoint.json'):
        with open('checkpoint.json', 'r') as f:
            checkpoint = json.load(f)
            # Restaurar estado
```

**Impacto:** 📊 Recuperación después de crash
**Esfuerzo:** ⏱️ 30 minutos
**Prioridad:** 🟡 MEDIA

---

### CATEGORÍA 5: USABILIDAD

#### 5.1 Configuración por archivo (config.ini)
**Actual:** Valores hardcodeados en el código
**Mejora:** Usar archivo de configuración

```ini
# config.ini
[server]
host = 192.168.56.1
port = 65432
buffer_size = 8192
block_timeout = 30

[logging]
log_level = INFO
log_file = server.log
```

**Implementación:**
```python
import configparser

config = configparser.ConfigParser()
config.read('config.ini')

HOST = config.get('server', 'host')
PORT = config.getint('server', 'port')
```

**Impacto:** 📊 No requiere modificar código
**Esfuerzo:** ⏱️ 20 minutos
**Prioridad:** 🟢 BAJA

---

#### 5.2 Dashboard web para monitoreo
**Actual:** GUI solo en servidor
**Mejora:** Flask/FastAPI web server para monitoreo remoto

```python
# app.py
from flask import Flask, jsonify
app = Flask(__name__)

@app.route('/api/status')
def status():
    return jsonify({
        'workers_connected': len(clients),
        'blocks_completed': sum(1 for b in image_blocks if b['status'] == 'completed'),
        'progress': 75.5,
        'eta_seconds': 120
    })

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
```

**Acceso:** http://servidor:5000/api/status

**Impacto:** 📊 Monitoreo remoto desde cualquier lugar
**Esfuerzo:** ⏱️ 90 minutos
**Prioridad:** 🟢 BAJA

---

#### 5.3 CLI (Command Line Interface)
**Actual:** Solo GUI
**Mejora:** Agregar CLI con argparse

```bash
# Uso
python server.py --host 192.168.1.100 --port 8000 --image image.png --workers 10
python worker.py --server 192.168.1.100 --email email@example.com --cid1 30468066 --cid2 30871648
```

**Impacto:** 📊 Automatización y scripting
**Esfuerzo:** ⏱️ 45 minutos
**Prioridad:** 🟢 BAJA

---

### CATEGORÍA 6: SEGURIDAD

#### 6.1 Encriptación TLS/SSL
**Actual:** Comunicación sin encriptar
**Mejora:** Usar SSL/TLS (certificados)

```python
import ssl

context = ssl.create_default_context(ssl.Purpose.CLIENT_AUTH)
context.load_cert_chain(
    certfile='server.crt',
    keyfile='server.key'
)

with context.wrap_socket(socket, server_side=True) as ssock:
    # Comunicación encriptada
```

**Impacto:** 📊 Protección contra sniffing de credenciales
**Esfuerzo:** ⏱️ 60 minutos
**Prioridad:** 🟡 MEDIA (si hay credenciales sensibles)

---

#### 6.2 Validación de integridad con HMAC
**Actual:** Solo hash MD5 (vulnerable a colisiones)
**Mejora:** Usar HMAC-SHA256

```python
import hmac
import hashlib

SECRET_KEY = "shared-secret-key"

def generate_hmac(data):
    return hmac.new(
        SECRET_KEY.encode(),
        data.encode(),
        hashlib.sha256
    ).hexdigest()

def verify_hmac(data, hmac_received):
    hmac_calculated = generate_hmac(data)
    return hmac.compare_digest(hmac_calculated, hmac_received)
```

**Impacto:** 📊 Prevención de tampering
**Esfuerzo:** ⏱️ 20 minutos
**Prioridad:** 🟡 MEDIA

---

#### 6.3 Rate limiting para prevenir DDoS
**Actual:** Servidor acepta conexiones sin límite
**Mejora:** Limitar conexiones por IP

```python
from collections import defaultdict
import time

connection_attempts = defaultdict(list)

def check_rate_limit(ip, max_connections=10, time_window=60):
    now = time.time()
    # Limpiar intentos antiguos
    connection_attempts[ip] = [
        t for t in connection_attempts[ip]
        if now - t < time_window
    ]
    
    if len(connection_attempts[ip]) >= max_connections:
        return False  # Rechazar conexión
    
    connection_attempts[ip].append(now)
    return True  # Aceptar conexión
```

**Impacto:** 📊 Protección contra ataques de negación de servicio
**Esfuerzo:** ⏱️ 20 minutos
**Prioridad:** 🟡 MEDIA

---

## 📅 PLAN DE IMPLEMENTACIÓN

### FASE 1: CORRECCIONES CRÍTICAS (Semana 1)
**Duración:** 8-10 horas

- [ ] 1.1 Implementar timeout de reassignment de bloques
  - Archivos: `server.py`
  - Tiempo: 20 min
  
- [ ] 1.2 Mejorar sincronización con locks en puntos críticos
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 30 min
  - Verificar: Tabla de acceso a `image_blocks` y `clients`
  
- [ ] 1.3 Implementar error handling robusto para desconexiones
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 45 min

- [ ] 1.4 Verificar configuración SQLite (WAL mode para integridad)
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 15 min

- [ ] 1.5 Testing end-to-end con 3+ workers
  - Tiempo: 90 min

---

### FASE 2: OPTIMIZACIONES DE RENDIMIENTO (Semana 2)
**Duración:** 6-8 horas

- [ ] 2.1 Vectorizar algoritmo de procesamiento con NumPy
  - Archivo: `worker.py`
  - Tiempo: 20 min
  - Impacto esperado: 50-100x más rápido
  
- [ ] 2.2 Implementar compresión zlib para transmisión
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 30 min
  - Impacto esperado: 70-80% menos ancho de banda

- [ ] 2.3 Implementar load balancing por least connected
  - Archivo: `server.py`
  - Tiempo: 25 min
  - Impacto esperado: 30-40% menos tiempo total

- [ ] 2.4 Agregar caché de bloques compilados
  - Archivo: `worker.py`
  - Tiempo: 15 min

- [ ] 2.5 Testing de rendimiento con imagen grande (4000x4000)
  - Tiempo: 60 min

---

### FASE 3: CONFIABILIDAD (Semana 3)
**Duración:** 5-7 horas

- [ ] 3.1 Implementar health check/heartbeat
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 30 min

- [ ] 3.2 Implementar persistencia de checkpoint
  - Archivo: `server.py`
  - Tiempo: 45 min

- [ ] 3.3 Logging mejorado y rotación de logs
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 30 min

- [ ] 3.4 Testing de recuperación ante fallos
  - Tiempo: 60 min

---

### FASE 4: USABILIDAD Y SEGURIDAD (Semana 4)
**Duración:** 5-6 horas

- [ ] 4.1 Agregar configuración por archivo (config.ini)
  - Archivos: Nuevos - `config.ini`, modificar `server.py`, `worker.py`
  - Tiempo: 30 min

- [ ] 4.2 Implementar CLI con argparse
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 45 min

- [ ] 4.3 Agregar encriptación HMAC
  - Archivos: `server.py`, `worker.py`
  - Tiempo: 30 min

- [ ] 4.4 Documentación de deployment
  - Tiempo: 45 min

---

### PRIORIZACIÓN RECOMENDADA INMEDIATA

**Orden por valor/esfuerzo:**

1. ✅ **Vectorizar NumPy** (5 min, +50-100x velocidad) - 🔴 CRÍTICA
2. ✅ **Timeout de reassignment** (20 min, evita bloqueos) - 🔴 CRÍTICA  
3. ✅ **Compresión zlib** (30 min, -70% ancho de banda) - 🔴 ALTA
4. ✅ **Config file** (20 min, sin hardcode) - 🟢 BAJA
5. ✅ **Load balancing mejorado** (25 min, -30% tiempo) - 🟡 MEDIA

---

## 📊 MÉTRICAS Y MONITOREO

### KPIs RECOMENDADOS

1. **Throughput**
   - Bloques procesados por segundo
   - MB procesados por segundo

2. **Latencia**
   - Tiempo promedio de procesamiento por bloque
   - Tiempo de ida y vuelta (RTT) de red

3. **Disponibilidad**
   - Tiempo de actividad (uptime) del servidor
   - Tasa de éxito de conexión

4. **Eficiencia**
   - Utilización de CPU
   - Utilización de memoria
   - Ancho de banda utilizado

### PUNTOS DE MEDICIÓN

```python
# En worker.py
START_TIME = time.time()
process_image_block(block)
PROCESSING_TIME = time.time() - START_TIME
THROUGHPUT = len(block) / PROCESSING_TIME  # bytes por segundo

# En server.py
TOTAL_TIME = (completed_blocks[-1]['timestamp'] - started_blocks[0]['timestamp'])
AVG_BLOCK_TIME = TOTAL_TIME / len(completed_blocks)
BLOCKS_PER_SECOND = len(completed_blocks) / TOTAL_TIME
```

---

## ✨ CONCLUSIÓN

El sistema RED es un **proyecto bien estructurado de computación distribuida** que demuestra correctamente conceptos de:
- Comunicación TCP/IP
- Sincronización multithreading
- Procesamiento paralelo
- Persistencia de datos
- Interfaz gráfica interactiva

**Puntos fuertes:**
- ✅ Arquitectura cliente-servidor clara
- ✅ Autenticación por equipos
- ✅ Logging completo
- ✅ GUI intuitiva
- ✅ Comunicación robusta con buffers

**Áreas de mejora:**
- ⚠️ Rendimiento de algoritmo (puede vectorizarse)
- ⚠️ Eficiencia de red (compresión, protocolo binario)
- ⚠️ Escalabilidad (asyncio para 1000+ workers)
- ⚠️ Confiabilidad (timeout, heartbeat)
- ⚠️ Seguridad (encriptación TLS)

**Recomendación:** Implementar las optimizaciones de Fase 1 y 2 para obtener máximo impacto (100-200x mejora de velocidad) con esfuerzo mínimo (2-3 horas).

---

**Documento generado:** 29 de mayo de 2026
**Equipo:** Código Enjambre  
**Versión:** 1.0

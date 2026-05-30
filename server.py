# Proyecto RED - Entrega Final
# Equipo: Código Enjambre 
# Participante 1: Andrés Vento, C.I. 30.468.066
# Participante 2: Lucia Spina, C.I. 30.871.648

import socket
import threading
import json
import tkinter as tk
from tkinter import ttk, scrolledtext, messagebox, filedialog
import time
import sqlite3 
import collections
from inspect import currentframe, getframeinfo
import hashlib
import csv
from PIL import Image, ImageTk, ImageDraw
Image.MAX_IMAGE_PIXELS = None  # Deshabilitar el límite de tamaño de imagen
import numpy as np
import random
import os
import queue
from threading import RLock
import errno
import traceback
import base64

def log_message(message, event_type=None, worker_id=None, ip=None, username=None, details=None, performance_metrics=None):
    """Registra un mensaje en la base de datos y actualiza la GUI."""
    try:
        # Insertar en la base de datos si se proporcionan los parámetros necesarios
        if event_type is not None and (('logs_enabled' in globals() and logs_enabled) or 'logs_enabled' not in globals()):
            insert_log(event_type, worker_id, ip, username, details or {}, performance_metrics or {})
            print(f"[{event_type}] {message}")  # Debug print
        
        # Actualizar la GUI a través de la cola segura
        if status_label and status_label.winfo_exists():
            gui_queue.put(lambda: status_label.config(text=message))
            gui_queue.put(refrescar_tabla)  # Forzar actualización de la tabla
        
        # Registrar en el log de depuración
        log_debug_ia(message)
        
    except Exception as e:
        print(f"Error en log_message: {e}")
        log_debug_ia(f"Error en log_message: {e}", level='ERROR')

def send_json_message(sock, message_dict):
    """Envía un mensaje JSON a través del socket especificado."""
    try:
        message_str = json.dumps(message_dict) + '\n'
        sock.sendall(message_str.encode('utf-8'))
    except Exception as e:
        log_debug_ia(f"Error al enviar mensaje JSON: {e}", level='ERROR')
        raise e

def start_server():
    """Inicia el servidor TCP/IP."""
    global server_socket, running
    try:
        server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        server_socket.bind((HOST, PORT))
        server_socket.listen(5)
        running = True
        log_message(f"Servidor iniciado en {HOST}:{PORT}", event_type="server_start")
        
        while running:
            try:
                client_sock, client_addr = server_socket.accept()
                client_handler = threading.Thread(target=handle_client_connection, 
                                               args=(client_sock, client_addr))
                client_handler.daemon = True
                client_handler.start()
            except socket.error:
                if running:  # Solo registrar error si aún debería estar corriendo
                    log_message("Error aceptando conexión", event_type="server_error")
                break
                
    except Exception as e:
        log_message(f"Error iniciando servidor: {e}", event_type="server_error")
        running = False

def stop_server():
    """Detiene el servidor y cierra todas las conexiones activas."""
    global running, server_socket, clients
    try:
        running = False
        
        # Notificar a todos los clientes
        shutdown_message = {
            "type": "server_shutdown",
            "payload": {"message": "El servidor se está apagando"}
        }
        
        with data_lock:
            for client_id, client_sock in list(clients.items()):
                try:
                    send_json_message(client_sock, shutdown_message)
                    client_sock.close()
                except:
                    pass  # Ignorar errores al cerrar conexiones
            clients.clear()
            client_details.clear()
        
        # Cerrar el socket del servidor
        if server_socket:
            server_socket.close()
            
        log_message("Servidor detenido", event_type="server_stop")
        
    except Exception as e:
        log_message(f"Error deteniendo servidor: {e}", event_type="server_error")

def handle_client_connection(client_sock, client_addr):
    """Maneja la conexión de un cliente."""
    client_id = None
    buffer = ""
    try:
        # Configurar socket para mantener la conexión viva
        client_sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        if hasattr(socket, 'TCP_KEEPIDLE'):  # Linux
            client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPIDLE, 60)
        elif hasattr(socket, 'TCP_KEEPALIVE'):  # macOS
            client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPALIVE, 60)
        if hasattr(socket, 'TCP_KEEPINTVL'):
            client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPINTVL, 60)
        if hasattr(socket, 'TCP_KEEPCNT'):
            client_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_KEEPCNT, 5)
        while running:
            try:
                data = client_sock.recv(BUFFER_SIZE)
                if not data:
                    log_debug_ia(f"Conexión cerrada por el cliente {client_addr}", level='INFO')
                    break
                buffer += data.decode('utf-8')
                while '\n' in buffer:
                    msg_str, buffer = buffer.split('\n', 1)
                    if not msg_str:
                        continue
                    def process_message(msg_str, client_sock, client_addr, current_client_id):
                        try:
                            message = json.loads(msg_str)
                            # Si es un login exitoso, encontrar el client_id por socket
                            if message.get("type") == "login" and current_client_id is None:
                                # Encontrar el client_id por socket después del login
                                for cid, sock in clients.items():
                                    if sock == client_sock:
                                        current_client_id = cid
                                        break
                            handle_client_message(message, client_sock, client_addr, current_client_id)
                        except json.JSONDecodeError:
                            log_message(f"Error decodificando JSON de {client_addr}", event_type="json_error", ip=client_addr[0])
                    threading.Thread(target=process_message, args=(msg_str, client_sock, client_addr, client_id), daemon=True).start()
            except socket.error as e:
                if e.errno == errno.ECONNRESET:
                    log_debug_ia(f"Conexión reseteada por el cliente {client_addr}", level='WARNING')
                elif e.errno == errno.EPIPE:
                    log_debug_ia(f"Broken pipe con el cliente {client_addr}", level='WARNING')
                else:
                    log_debug_ia(f"Error de socket con el cliente {client_addr}: {e}", level='ERROR')
                break
    except Exception as e:
        log_message(f"Error en conexión con {client_addr}: {e}", event_type="connection_error", ip=client_addr[0])
    finally:
        # Limpiar recursos del cliente
        # Buscar client_id por socket si no se tiene
        if client_id is None:
            client_id = find_client_id_by_socket(client_sock)
        
        if client_id and client_id in clients:
            with data_lock:
                # Devolver bloques asignados a la cola
                for block in image_blocks:
                    if block.get('assigned_worker') == client_id and block['status'] == 'processing':
                        block['status'] = 'pending'
                        block.pop('assigned_worker', None)
                        block.pop('assignment_time', None)
                        block_queue.append(block)
                
                clients.pop(client_id, None)
                client_details.pop(client_id, None)
                
                log_message(f"Cliente {client_id} desconectado y recursos liberados",
                           event_type="client_disconnected",
                           worker_id=client_id,
                           ip=client_addr[0])
        try:
            client_sock.close()
        except:
            pass
        
        # Intentar redistribuir bloques si hay otros workers disponibles
        if image_processing_active and block_queue:
            distribute_blocks_to_workers()

def format_message_for_log(message):
    """Formatea un mensaje para el log, acortando datos grandes como los de imagen."""
    try:
        # Crear una copia para no modificar el diccionario original
        msg_copy = json.loads(json.dumps(message))
        payload = msg_copy.get("payload", {})
        
        if "image_data" in payload:
            data_size = len(json.dumps(payload.get('image_data','')))
            payload['image_data'] = f"[...datos de imagen, {data_size} bytes...]"
            
        if "processed_data" in payload:
            data_size = len(json.dumps(payload.get('processed_data','')))
            payload['processed_data'] = f"[...datos procesados, {data_size} bytes...]"
            
        return msg_copy
    except (json.JSONDecodeError, TypeError):
        return message # Devuelve el original si no se puede procesar

def handle_client_message(message, client_sock, client_addr, client_id):
    """Procesa los mensajes recibidos de los clientes."""
    msg_type = message.get("type")
    payload = message.get("payload", {})
    
    try:
        log_debug_ia(f"Recibido mensaje tipo {msg_type} de {client_id}", level='INFO')
        
        if msg_type == "login":
            username = payload.get("username")
            password = payload.get("password")
            
            # Verificar credenciales
            auth_result = verify_team_credentials(username, password)
            if auth_result['valid']:
                # Generar ID único para el cliente
                new_client_id = f"worker_{int(time.time())}_{random.randint(1000, 9999)}"
                
                # Formatear nombres de participantes
                participantes = f"{auth_result['nombre_i']}"
                if auth_result['nombre_ii']:
                    participantes += f" - {auth_result['nombre_ii']}"
                
                with data_lock:
                    clients[new_client_id] = client_sock
                    client_details[new_client_id] = {
                        'username': username,
                        'team_name': auth_result['team_name'],
                        'participantes': participantes,
                        'processing': False  # Inicialmente no está procesando nada
                    }
                
                response = {
                    "type": "login_success",
                    "payload": {
                        "message": "Login exitoso",
                        "client_id": new_client_id,
                        "team_name": auth_result['team_name'],
                        "participantes": participantes
                    }
                }
                send_json_message(client_sock, response)
                
                log_message(f"Login exitoso para {username}",
                          event_type="login_success",
                          worker_id=new_client_id,
                          ip=client_addr[0],
                          username=username,
                          details={
                              "team_name": auth_result['team_name'],
                              "participantes": participantes
                          })
                
                # Intentar distribuir bloques al nuevo worker
                distribute_blocks_to_workers()
                
            else:
                response = {
                    "type": "login_failure",
                    "payload": {"message": auth_result.get('error', 'Credenciales inválidas')}
                }
                send_json_message(client_sock, response)
                log_message(f"Login fallido para {username}",
                          event_type="login_failure",
                          ip=client_addr[0],
                          username=username,
                          details={"error": auth_result.get('error')})
                
        elif msg_type == "IMAGE_BLOCK_COMPLETED":
            handle_image_block_completed(client_id, payload, client_addr, client_sock)
            # Marcar al worker como disponible después de completar el bloque
            with data_lock:
                if client_id in client_details:
                    client_details[client_id]['processing'] = False
            # Intentar distribuir más bloques
            distribute_blocks_to_workers()
            
        elif msg_type == "BLOCK_REJECTED":
            handle_block_rejected(client_id, payload, client_addr)
            
        elif msg_type == "IMAGE_BLOCK_ERROR":
            handle_image_block_error(client_id, payload, client_addr)
            # Marcar al worker como disponible después de un error
            with data_lock:
                if client_id in client_details:
                    client_details[client_id]['processing'] = False
            # Intentar distribuir más bloques
            distribute_blocks_to_workers()
            
        elif msg_type == "logout":
            handle_client_logout(client_id, client_addr)
            
    except Exception as e:
        stack_trace = traceback.format_exc()
        log_debug_ia(f"Error procesando mensaje de {client_id}: {e}", level='ERROR', stack_trace=stack_trace)
        try:
            error_response = {
                "type": "error",
                "payload": {"message": f"Error en el servidor: {str(e)}", "stack_trace": stack_trace}
            }
            send_json_message(client_sock, error_response)
        except Exception as send_err:
            log_debug_ia(f"Error enviando mensaje de error al cliente: {send_err}", level='CRITICAL')
        # No hacer pass, registrar todo

# --- Base de datos de Depuración para IA ---
def init_debug_db():
    """Inicializa la tabla de logs de depuración interna para la IA."""
    conn = sqlite3.connect('logs_red.db')
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS ia_debug_logs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            timestamp TEXT,
            source_file TEXT,
            function_name TEXT,
            line_number INTEGER,
            log_level TEXT,
            message TEXT
        )
    ''')
    conn.commit()
    conn.close()

def log_debug_ia(message, level='INFO'):
    """Registra un mensaje en el log de depuración de la IA."""
    try:
        frame = currentframe().f_back
        frameinfo = getframeinfo(frame)
        conn = sqlite3.connect('logs_red.db')
        c = conn.cursor()
        c.execute('''
            INSERT INTO ia_debug_logs (timestamp, source_file, function_name, line_number, log_level, message)
            VALUES (datetime('now', 'localtime'), ?, ?, ?, ?, ?)
        ''', (frameinfo.filename.split('/')[-1], frameinfo.function, frameinfo.lineno, level, message))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"ERROR en log_debug_ia: {e}")

# --- Base de datos de Equipos de Estudiantes ---
def init_teams_db():
    """Inicializa la tabla de equipos si no existe."""
    try:
        conn = sqlite3.connect('logs_red.db')
        c = conn.cursor()
        
        # Crear tabla de equipos si no existe
        c.execute('''CREATE TABLE IF NOT EXISTS teams
                    (id INTEGER PRIMARY KEY AUTOINCREMENT,
                     correo TEXT UNIQUE NOT NULL,
                     team_name TEXT NOT NULL,
                     cedula_i TEXT NOT NULL,
                     nombre_i TEXT NOT NULL,
                     cedula_ii TEXT,
                     nombre_ii TEXT,
                     hash_md5 TEXT NOT NULL)''')
        
        conn.commit()
        conn.close()
        log_debug_ia("Tabla teams inicializada correctamente", level='INFO')
    except Exception as e:
        log_debug_ia(f"Error inicializando tabla teams: {e}", level='ERROR')

def load_teams_from_csv():
    """Carga los datos de equipos desde el archivo CSV."""
    try:
        conn = sqlite3.connect('logs_red.db')
        c = conn.cursor()
        
        # Limpiar tabla existente
        c.execute('DELETE FROM teams')
        
        # Cargar datos desde el CSV
        with open('data_teams.csv', 'r', encoding='utf-8') as f:
            csv_reader = csv.reader(f)
            for row in csv_reader:
                if len(row) >= 7:
                    # Limpiar campos de comillas y espacios
                    correo = row[0].strip("'").strip()
                    team_name = row[1].strip("'").strip()
                    cedula_i = row[2].strip("'").strip()
                    nombre_i = row[3].strip("'").strip()
                    cedula_ii = row[4].strip("'").strip() if row[4].strip("'").strip() else None
                    nombre_ii = row[5].strip("'").strip() if row[5].strip("'").strip() else None
                    hash_md5 = row[6].strip("'").strip()
                    
                    # Eliminar cualquier salto de línea en el hash
                    hash_md5 = hash_md5.replace('\n', '').replace('\r', '')
                    
                    c.execute('''INSERT INTO teams 
                                (correo, team_name, cedula_i, nombre_i, cedula_ii, nombre_ii, hash_md5)
                                VALUES (?, ?, ?, ?, ?, ?, ?)''',
                            (correo, team_name, cedula_i, nombre_i, cedula_ii, nombre_ii, hash_md5))
        
        conn.commit()
        conn.close()
        log_debug_ia("Datos de equipos cargados exitosamente", level='INFO')
    except Exception as e:
        log_debug_ia(f"Error cargando datos de equipos: {e}", level='ERROR')

def verify_team_credentials(correo, hash_md5):
    """Verifica las credenciales de un equipo."""
    try:
        conn = sqlite3.connect('logs_red.db')
        c = conn.cursor()
        
        c.execute("""
            SELECT team_name, nombre_i, nombre_ii, hash_md5 
            FROM teams 
            WHERE correo = ?
        """, (correo,))
        
        result = c.fetchone()
        conn.close()
        
        if result:
            stored_hash = result[3].strip() if result[3] else ''  # Limpiar el hash almacenado
            if stored_hash == hash_md5:
                return {
                    'valid': True,
                    'team_name': result[0],
                    'nombre_i': result[1],
                    'nombre_ii': result[2] if result[2] else '',
                    'error': None
                }
            else:
                log_debug_ia(f"Hash no coincide para {correo}. Esperado: {stored_hash}, Recibido: {hash_md5}", level='WARNING')
        else:
            log_debug_ia(f"No se encontró el equipo con correo: {correo}", level='WARNING')
        
        return {
            'valid': False,
            'error': 'Credenciales inválidas'
        }
    except Exception as e:
        log_debug_ia(f"Error verificando credenciales: {e}", level='ERROR')
        return {
            'valid': False,
            'error': f'Error en la base de datos: {str(e)}'
        }

# --- Funciones de Procesamiento de Imágenes ---
def load_and_process_image(image_path):
    """Carga una imagen y la convierte a formato numpy array."""
    try:
        image = Image.open(image_path)
        # Convertir a RGB si es necesario
        if image.mode != 'RGB':
            image = image.convert('RGB')
        return np.array(image)
    except Exception as e:
        log_debug_ia(f"Error cargando imagen: {e}", level='ERROR')
        return None

def divide_image_into_blocks(image_array, rows, cols):
    """Divide una imagen en bloques según la matriz especificada."""
    try:
        height, width, channels = image_array.shape
        block_height = height // rows
        block_width = width // cols
        
        blocks = []
        for i in range(rows):
            for j in range(cols):
                y_start = i * block_height
                y_end = (i + 1) * block_height if i < rows - 1 else height
                x_start = j * block_width
                x_end = (j + 1) * block_width if j < cols - 1 else width
                
                block = image_array[y_start:y_end, x_start:x_end]
                blocks.append({
                    'block_id': f"block_{i}_{j}",
                    'row': i,
                    'col': j,
                    'x_start': x_start,
                    'y_start': y_start,
                    'data': block,
                    'status': 'pending'  # pending, processing, completed, error
                })
        
        return blocks
    except Exception as e:
        log_debug_ia(f"Error dividiendo imagen: {e}", level='ERROR')
        return []

def apply_bit_shift_algorithm(image_block):
    """Aplica el algoritmo de desplazamiento de bits a un bloque de imagen."""
    try:
        # Convertir a uint8 para operaciones de bits
        block = image_block.astype(np.uint8)
        
        # Desplazar bits: mover cada bit una posición a la izquierda
        # Para cada canal RGB
        for channel in range(3):
            # Desplazar bits a la izquierda y rotar
            shifted = np.left_shift(block[:, :, channel], 1)
            # Rotar el bit más significativo al menos significativo
            rotated = np.bitwise_or(shifted, np.right_shift(block[:, :, channel], 7))
            block[:, :, channel] = rotated
        
        return block
    except Exception as e:
        log_debug_ia(f"Error aplicando algoritmo de bits: {e}", level='ERROR')
        return image_block

def reverse_bit_shift_algorithm(image_block):
    """Revierte el algoritmo de desplazamiento de bits."""
    try:
        # Convertir a uint8 para operaciones de bits
        block = image_block.astype(np.uint8)
        
        # Revertir el desplazamiento: mover cada bit una posición a la derecha
        for channel in range(3):
            # Desplazar bits a la derecha y rotar
            shifted = np.right_shift(block[:, :, channel], 1)
            # Rotar el bit menos significativo al más significativo
            rotated = np.bitwise_or(shifted, np.left_shift(block[:, :, channel], 7))
            block[:, :, channel] = rotated
        
        return block
    except Exception as e:
        log_debug_ia(f"Error revirtiendo algoritmo de bits: {e}", level='ERROR')
        return image_block

def calculate_block_hash(block_data):
    """Calcula el hash personalizado de un bloque de imagen."""
    try:
        # Convertir el array numpy a bytes para el hash
        block_bytes = block_data.tobytes()
        # Usar MD5 por ahora (se puede cambiar por algoritmo propio más adelante)
        hash_result = hashlib.md5(block_bytes).hexdigest()
        log_debug_ia(f"Hash calculado exitosamente: {hash_result[:8]}...", level='INFO')
        return hash_result
    except Exception as e:
        log_debug_ia(f"Error calculando hash del bloque: {e}", level='ERROR')
        raise e  # Re-lanzar la excepción en lugar de retornar None

def reconstruct_image_from_blocks(blocks, original_shape, rows, cols):
    """Reconstruye la imagen original desde los bloques procesados."""
    try:
        height, width, channels = original_shape
        reconstructed = np.zeros((height, width, channels), dtype=np.uint8)
        
        for block in blocks:
            if block['status'] == 'completed':
                row, col = block['row'], block['col']
                block_height, block_width = height // rows, width // cols
                y_start, x_start = row * block_height, col * block_width
                y_end = (row + 1) * block_height if row < rows - 1 else height
                x_end = (col + 1) * block_width if col < cols - 1 else width
                
                # Usar el resultado del worker, no la data original
                processed_data = block.get('processed_result')
                if processed_data is not None:
                    reconstructed[y_start:y_end, x_start:x_end] = processed_data
        
        return reconstructed
    except Exception as e:
        log_debug_ia(f"Error reconstruyendo imagen: {e}", level='ERROR')
        return None

# --- Funciones de la Interfaz de Gestión de Imágenes ---
def create_image_management_window():
    """Crea la ventana de gestión de imágenes."""
    global image_preview_window, current_image, image_blocks, image_rows, image_cols
    
    image_preview_window = tk.Toplevel(root)
    image_preview_window.title("Gestión de Imágenes de Alta Resolución - RED")
    image_preview_window.geometry("1200x800")
    
    # Frame principal
    main_frame = tk.Frame(image_preview_window)
    main_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)
    
    # Frame izquierdo - Controles
    control_frame = tk.LabelFrame(main_frame, text="Controles de Imagen")
    control_frame.pack(side=tk.LEFT, fill=tk.Y, padx=(0, 10))
    
    # Botón para cargar imagen
    load_button = tk.Button(control_frame, text="Cargar Imagen", command=load_image)
    load_button.pack(pady=5, padx=10, fill=tk.X)
    
    # Frame para configuración de división
    division_frame = tk.LabelFrame(control_frame, text="División de Imagen")
    division_frame.pack(fill=tk.X, padx=10, pady=10)
    
    tk.Label(division_frame, text="Filas:").pack(anchor=tk.W)
    rows_var = tk.StringVar(value="40")
    rows_entry = tk.Entry(division_frame, textvariable=rows_var, width=10)
    rows_entry.pack(fill=tk.X, pady=2)
    
    tk.Label(division_frame, text="Columnas:").pack(anchor=tk.W, pady=(10, 0))
    cols_var = tk.StringVar(value="30")
    cols_entry = tk.Entry(division_frame, textvariable=cols_var, width=10)
    cols_entry.pack(fill=tk.X, pady=2)
    
    # Botón para dividir imagen
    divide_button = tk.Button(control_frame, text="Dividir Imagen", command=lambda: divide_image(int(rows_var.get()), int(cols_var.get())))
    divide_button.pack(pady=5, padx=10, fill=tk.X)
    
    # Botón para iniciar procesamiento
    process_button = tk.Button(control_frame, text="Iniciar Procesamiento", command=start_image_processing)
    process_button.pack(pady=5, padx=10, fill=tk.X)
    
    # Botón para detener procesamiento
    stop_process_button = tk.Button(control_frame, text="Detener Procesamiento", command=stop_image_processing, fg="red")
    stop_process_button.pack(pady=5, padx=10, fill=tk.X)
    
    # Botón para actualización manual de imagen
    refresh_image_button = tk.Button(control_frame, text="Actualizar Vista de Imagen", 
                                   command=lambda: gui_queue.put(lambda: display_image_preview(current_image, image_blocks)))
    refresh_image_button.pack(pady=5, padx=10, fill=tk.X)
    
    # Frame para controles de optimización
    optimization_frame = tk.LabelFrame(control_frame, text="Optimizaciones")
    optimization_frame.pack(fill=tk.X, padx=10, pady=10)
    
    # Variable para control de verificación de hash
    global hash_verification_var
    hash_verification_var = tk.BooleanVar(value=True)
    
    def toggle_hash_verification():
        global hash_verification_enabled
        hash_verification_enabled = hash_verification_var.get()
        status = "HABILITADA" if hash_verification_enabled else "DESHABILITADA"
        log_message(f"Verificación de hash {status}")
    
    hash_checkbox = tk.Checkbutton(optimization_frame, text="Verificar Hash (acelera si deshabilitado)", 
                                  variable=hash_verification_var, command=toggle_hash_verification)
    hash_checkbox.pack(anchor=tk.W, pady=2)
    
    # Variable para control de frecuencia de actualización de imagen
    global image_update_frequency_var
    image_update_frequency_var = tk.IntVar(value=30)
    
    def update_image_frequency():
        global image_update_frequency
        image_update_frequency = image_update_frequency_var.get()
        log_message(f"Frecuencia de actualización de imagen: cada {image_update_frequency} bloques")
    
    tk.Label(optimization_frame, text="Actualizar imagen cada N bloques:").pack(anchor=tk.W, pady=(10,0))
    frequency_scale = tk.Scale(optimization_frame, from_=30, to=100, orient=tk.HORIZONTAL, 
                              variable=image_update_frequency_var, command=lambda x: update_image_frequency())
    frequency_scale.pack(fill=tk.X, pady=2)
    
    # Frame para información de la imagen
    info_frame = tk.LabelFrame(control_frame, text="Información")
    info_frame.pack(fill=tk.X, padx=10, pady=10)
    
    global image_info_label, image_block_counter_label, image_pending_label, image_processing_label
    image_info_label = tk.Label(info_frame, text="No hay imagen cargada", wraplength=200, justify="left", anchor="w")
    image_info_label.pack(pady=2, anchor="w")

    image_block_counter_label = tk.Label(info_frame, text="Procesados: 0", anchor="w", justify="left")
    image_block_counter_label.pack(pady=2, anchor="w")
    image_pending_label = tk.Label(info_frame, text="Pendientes: 0", anchor="w", justify="left")
    image_pending_label.pack(pady=2, anchor="w")
    image_processing_label = tk.Label(info_frame, text="Procesando: 0", anchor="w", justify="left")
    image_processing_label.pack(pady=2, anchor="w")
    
    # Indicador de rendimiento
    global performance_label
    performance_label = tk.Label(info_frame, text="Rendimiento: Normal", fg="green")
    performance_label.pack(pady=5)
    
    # Frame derecho - Preview de imagen
    preview_frame = tk.LabelFrame(main_frame, text="Preview de Imagen")
    preview_frame.pack(side=tk.RIGHT, fill=tk.BOTH, expand=True)
    
    global image_canvas
    image_canvas = tk.Canvas(preview_frame, bg="white")
    image_canvas.pack(fill=tk.BOTH, expand=True, padx=10, pady=10)
    
    # Scrollbars para el canvas
    h_scrollbar = tk.Scrollbar(preview_frame, orient=tk.HORIZONTAL, command=image_canvas.xview)
    v_scrollbar = tk.Scrollbar(preview_frame, orient=tk.VERTICAL, command=image_canvas.yview)
    image_canvas.configure(xscrollcommand=h_scrollbar.set, yscrollcommand=v_scrollbar.set)
    
    h_scrollbar.pack(side=tk.BOTTOM, fill=tk.X)
    v_scrollbar.pack(side=tk.RIGHT, fill=tk.Y)
    image_canvas.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

    # Cargar la imagen por defecto al abrir la ventana, después de que esté dibujada
    image_preview_window.after(100, lambda: load_image(DEFAULT_IMAGE_PATH))
    
    # Manejar cierre de ventana de preview
    def on_preview_closing():
        if image_processing_active:
            if messagebox.askyesno("Detener Procesamiento", 
                                 "¿Desea detener el procesamiento de imagen al cerrar esta ventana?"):
                stop_image_processing()
        image_preview_window.destroy()
    
    image_preview_window.protocol("WM_DELETE_WINDOW", on_preview_closing)

def load_image(file_path=None):
    """Carga una imagen desde archivo. Si no se provee ruta, abre el diálogo."""
    global current_image, image_blocks
    
    if not file_path:
        file_path = filedialog.askopenfilename(
            title="Seleccionar Imagen",
            filetypes=[("Imágenes", "*.png *.jpg *.jpeg *.bmp *.gif"), ("Todos los archivos", "*.*")]
        )
    
    if file_path:
        if not os.path.exists(file_path):
            messagebox.showerror("Error", f"No se pudo encontrar el archivo de imagen:\n{file_path}")
            return

        try:
            current_image = load_and_process_image(file_path)
            if current_image is not None:
                image_blocks = []  # Reiniciar bloques al cargar nueva imagen
                display_image_preview(current_image) # Mostrar imagen original sin bloques
                image_info_label.config(text=f"Imagen cargada: {os.path.basename(file_path)}\nTamaño: {current_image.shape[1]}x{current_image.shape[0]}")
                log_message(f"Imagen cargada exitosamente: {file_path}")
            else:
                messagebox.showerror("Error", f"No se pudo cargar la imagen: {file_path}")
        except Exception as e:
            messagebox.showerror("Error", f"Error al cargar la imagen: {e}")

def display_image_preview(image_array, blocks=None):
    """Muestra la imagen en el canvas con overlays de bloques según su estado."""
    try:
        base_image = Image.fromarray(image_array)
        img_width, img_height = base_image.size
        
        # Optimización: usar imagen de menor resolución para preview (máximo 800px)
        max_preview_size = 800
        if img_width > max_preview_size or img_height > max_preview_size:
            scale_factor = min(max_preview_size / img_width, max_preview_size / img_height)
            new_width = int(img_width * scale_factor)
            new_height = int(img_height * scale_factor)
            preview_image = base_image.resize((new_width, new_height), Image.Resampling.LANCZOS)
            log_debug_ia(f"Imagen redimensionada para preview: {img_width}x{img_height} -> {new_width}x{new_height}", level='INFO')
        else:
            preview_image = base_image
            scale_factor = 1.0
        
        preview = preview_image.convert('RGBA')

        if blocks:
            # Aplicar una base muy opaca que se revelará trozo a trozo
            overlay = Image.new('RGBA', preview.size, (0, 0, 0, 0))
            draw = ImageDraw.Draw(overlay)
            faded = preview.copy()
            faded.putalpha(40)
            preview = faded

            for block in blocks:
                status = block['status']
                # Escalar coordenadas del bloque para la imagen de preview
                x_start = int(block['x_start'] * scale_factor)
                y_start = int(block['y_start'] * scale_factor)

                if status == 'completed':
                    processed_data = block.get('processed_result')
                    if processed_data is not None:
                        # Redimensionar el bloque procesado para el preview
                        block_img = Image.fromarray(processed_data.astype(np.uint8)).convert('RGBA')
                        if scale_factor != 1.0:
                            block_height, block_width = processed_data.shape[:2]
                            new_block_width = int(block_width * scale_factor)
                            new_block_height = int(block_height * scale_factor)
                            block_img = block_img.resize((new_block_width, new_block_height), Image.Resampling.LANCZOS)
                        preview.paste(block_img, (x_start, y_start))
                else:
                    # Escalar dimensiones del bloque
                    block_height, block_width = block['data'].shape[:2]
                    scaled_block_width = int(block_width * scale_factor)
                    scaled_block_height = int(block_height * scale_factor)
                    x_end, y_end = x_start + scaled_block_width, y_start + scaled_block_height
                    
                    if status == 'processing':
                        # Dibujar rectángulo amarillo con icono de procesamiento
                        draw.rectangle([x_start, y_start, x_end, y_end], fill=(255, 255, 0, 80))  # Amarillo
                        # Agregar icono de procesamiento centrado
                        icon_size = min(scaled_block_width, scaled_block_height) // 3
                        if icon_size > 5:
                            center_x = x_start + scaled_block_width // 2
                            center_y = y_start + scaled_block_height // 2
                            # Dibujar círculo de procesamiento
                            draw.ellipse([center_x - icon_size//2, center_y - icon_size//2, 
                                        center_x + icon_size//2, center_y + icon_size//2], 
                                       fill=(255, 165, 0, 200), outline=(255, 140, 0, 255), width=2)
                    elif status == 'error':
                        draw.rectangle([x_start, y_start, x_end, y_end], fill=(255, 0, 0, 120))  # Rojo
            
            preview = Image.alpha_composite(preview, overlay)

        # Lógica de redimensionado para el canvas - CORREGIDA
        canvas_width = image_canvas.winfo_width()
        canvas_height = image_canvas.winfo_height()
        
        # Usar el scale_factor ya calculado para la preview, no recalcular
        final_scale = scale_factor
        new_width, new_height = int(img_width * final_scale), int(img_height * final_scale)
        
        if new_width > 0 and new_height > 0:
            # La imagen ya está redimensionada correctamente, solo ajustar al canvas si es necesario
            if canvas_width > 1 and canvas_height > 1:
                # Ajustar al canvas manteniendo proporción
                canvas_scale_x = canvas_width / new_width if new_width > 0 else 1
                canvas_scale_y = canvas_height / new_height if new_height > 0 else 1
                canvas_scale = min(canvas_scale_x, canvas_scale_y, 1.0)
                
                if canvas_scale < 1.0:
                    final_width = int(new_width * canvas_scale)
                    final_height = int(new_height * canvas_scale)
                    preview = preview.resize((final_width, final_height), Image.Resampling.LANCZOS)
                    final_scale *= canvas_scale

        photo = ImageTk.PhotoImage(preview)
        image_canvas.delete("all")
        image_canvas.create_image(0, 0, anchor=tk.NW, image=photo)
        image_canvas.image = photo
        image_canvas.configure(scrollregion=image_canvas.bbox("all"))

        if blocks:
            # Lógica de dibujado de la rejilla corregida usando el scale_factor correcto
            x_boundaries, y_boundaries = set(), set()
            for b in blocks:
                x_boundaries.add(b['x_start'])
                y_boundaries.add(b['y_start'])
                x_boundaries.add(b['x_start'] + b['data'].shape[1])
                y_boundaries.add(b['y_start'] + b['data'].shape[0])

            # Limitar las líneas a los bordes de la imagen preview
            max_x = int(img_width * final_scale) - 1
            max_y = int(img_height * final_scale) - 1
            for x in sorted(list(x_boundaries)):
                scaled_x = int(x * final_scale)
                if 0 <= scaled_x <= max_x:
                    image_canvas.create_line(scaled_x, 0, scaled_x, max_y, fill="blue", width=1)
            for y in sorted(list(y_boundaries)):
                scaled_y = int(y * final_scale)
                if 0 <= scaled_y <= max_y:
                    image_canvas.create_line(0, scaled_y, max_x, scaled_y, fill="blue", width=1)

    except Exception as e:
        log_debug_ia(f"Error CRÍTICO en display_image_preview: {e}", level='CRITICAL')

def divide_image(rows, cols):
    """Divide la imagen actual en bloques."""
    global image_blocks, image_rows, image_cols, current_image, image_processing_active, block_queue
    
    if current_image is None:
        messagebox.showwarning("Advertencia", "Debe cargar una imagen primero")
        return
    
    try:
        with data_lock:
            image_blocks = divide_image_into_blocks(current_image, rows, cols)
            image_rows = rows
            image_cols = cols
            
            # Preprocesar todos los bloques al dividir la imagen (optimización)
            log_message("Preprocesando bloques de imagen...")
            for i, block in enumerate(image_blocks):
                block['processed_data'] = apply_bit_shift_algorithm(block['data'])
                block['hash'] = calculate_block_hash(block['processed_data'])
                # Mostrar progreso cada 100 bloques
                if (i + 1) % 100 == 0:
                    log_message(f"Preprocesados {i + 1}/{len(image_blocks)} bloques")
            log_message(f"Preprocesamiento completado: {len(image_blocks)} bloques listos")
            
            # La imagen está dividida, pero el procesamiento aún no ha comenzado
            image_processing_active = False
            block_queue = [] # La cola se llenará al iniciar el procesamiento

        # Actualizaciones de la GUI a través de la cola segura
        gui_queue.put(lambda: display_image_preview(current_image, image_blocks))
        gui_queue.put(lambda: image_info_label.config(text=f"Imagen dividida en {rows}x{cols} = {len(image_blocks)} bloques\nBloques listos para procesamiento"))
        gui_queue.put(update_counters)

        log_message(f"Imagen dividida en {rows}x{cols} bloques")

    except Exception as e:
        messagebox.showerror("Error", f"Error al dividir la imagen: {e}")

def start_image_processing():
    """Inicia el procesamiento distribuido de la imagen."""
    global image_processing_active, block_queue
    
    if not image_blocks:
        messagebox.showwarning("Advertencia", "Debe dividir una imagen primero")
        return
    
    if not clients:
        messagebox.showwarning("Advertencia", "No hay workers conectados")
        return
    
    try:
        with data_lock:
            # Crear cola de bloques pendientes y barajarla para distribución aleatoria
            block_queue = [block for block in image_blocks if block['status'] == 'pending']
            random.shuffle(block_queue)
            
            if not block_queue:
                messagebox.showinfo("Info", "No hay bloques pendientes para procesar")
                return
            
            image_processing_active = True
        
        # Distribuir bloques a workers disponibles
        distribute_blocks_to_workers()
        
        # Actualizar contadores en la GUI
        gui_queue.put(update_counters)
        gui_queue.put(lambda: image_info_label.config(text=f"Procesamiento iniciado\n{len(block_queue)} bloques en cola"))

        log_message(f"Iniciado procesamiento de {len(block_queue)} bloques")
        
    except Exception as e:
        messagebox.showerror("Error", f"Error al iniciar procesamiento: {e}")

def distribute_blocks_to_workers():
    """Distribuye los bloques de imagen entre los workers disponibles."""
    if not image_blocks:
        log_debug_ia("No hay bloques para distribuir", level='WARNING')
        return

    with data_lock:
        # Obtener bloques pendientes y workers disponibles
        pending_blocks = [b for b in image_blocks if b['status'] == 'pending']
        random.shuffle(pending_blocks)  # Asignación aleatoria
        available_workers = [
            worker_id for worker_id, details in client_details.items()
            if worker_id in clients and not details.get('processing', False)
        ]

        if not pending_blocks:
            log_debug_ia("No hay bloques pendientes para distribuir", level='INFO')
            return

        if not available_workers:
            log_debug_ia("No hay workers disponibles para distribuir bloques", level='INFO')
            return

        log_debug_ia(f"Distribuyendo bloques. Pendientes: {len(pending_blocks)}, Workers disponibles: {len(available_workers)}", level='INFO')

        # Distribuir un bloque por worker disponible
        for worker_id in available_workers:
            if not pending_blocks:  # Si ya no hay bloques pendientes, terminar
                break

            block = pending_blocks.pop(0)  # Tomar un bloque al azar (ya barajado)
            try:
                # Marcar al worker como ocupado antes de enviar el bloque
                client_details[worker_id]['processing'] = True
                send_block_to_worker(block, worker_id)
                log_debug_ia(f"Bloque {block['block_id']} asignado a worker {worker_id}", level='INFO')
            except Exception as e:
                log_debug_ia(f"Error enviando bloque {block['block_id']} a worker {worker_id}: {e}", level='ERROR')
                # Si falla el envío, devolver el bloque a pendientes y marcar al worker como disponible
                block['status'] = 'pending'
                client_details[worker_id]['processing'] = False
                pending_blocks.append(block)

def handle_block_rejected(client_id, payload, client_addr):
    """Maneja el rechazo de un bloque por parte de un worker."""
    block_id = payload.get('block_id')
    reason = payload.get('reason')
    
    log_debug_ia(f"Worker {client_id} rechazó bloque {block_id}. Razón: {reason}", level='WARNING')
    
    with data_lock:
        # Buscar el bloque rechazado
        for block in image_blocks:
            if block['block_id'] == block_id:
                block['status'] = 'pending'
                if 'assigned_worker' in block:
                    del block['assigned_worker']
                break
        
        # Marcar al worker como no procesando
        if client_id in client_details:
            client_details[client_id]['processing'] = False
    
    # Intentar redistribuir los bloques
    distribute_blocks_to_workers()

def send_block_to_worker(block, worker_id):
    """Envía un bloque de imagen a un worker específico."""
    try:
        if worker_id not in clients:
            with data_lock:
                block['status'] = 'pending'
                block.pop('assigned_worker', None)
                block_queue.append(block)
                log_debug_ia(f"Worker {worker_id} no encontrado, bloque {block['block_id']} devuelto a la cola", level='WARNING')
            return
        
        client_sock = clients[worker_id]
        
        # ---> INICIO: Bloque de codificación para envío optimizado <---
        processed_data = block['processed_data']
        # 1. Convertir el array de NumPy a bytes.
        image_bytes = processed_data.tobytes()
        # 2. Codificar los bytes a Base64 y luego a una cadena utf-8.
        image_b64 = base64.b64encode(image_bytes).decode('utf-8')

        block_data = {
            'type': 'IMAGE_BLOCK',
            'payload': {
                'block_id': block['block_id'],
                'row': block['row'],
                'col': block['col'],
                # 3. Enviar la cadena Base64 junto con metadatos para reconstrucción.
                'image_data_b64': image_b64,
                'shape': processed_data.shape,
                'dtype': str(processed_data.dtype),
                'hash': block['hash'],
                'algorithm': 'bit_shift'
    }
}
# ---> FIN: Bloque de codificación para envío optimizado <---

        send_json_message(client_sock, block_data)
        
        with data_lock:
            block['status'] = 'processing'
            block['assigned_worker'] = worker_id
            block['assignment_time'] = time.time()
        
        gui_queue.put(lambda: display_image_preview(current_image, image_blocks))
        log_message(f"Bloque {block['block_id']} enviado a {worker_id}")
        
    except Exception as e:
        log_message(f"Error enviando bloque {block['block_id']} a {worker_id}: {e}")
        with data_lock:
            block['status'] = 'pending'
            block.pop('assigned_worker', None)
            block_queue.append(block)
        gui_queue.put(lambda: display_image_preview(current_image, image_blocks))

def find_client_id_by_socket(client_sock):
    """Encuentra el client_id basado en el socket del cliente."""
    for cid, sock in clients.items():
        if sock == client_sock:
            return cid
    return None

def handle_image_block_completed(client_id, payload, client_addr, client_sock=None):
    """
    Maneja un bloque de imagen procesado exitosamente, decodificando desde Base64.
    """
    import traceback
    
    # Si client_id es None, intentar encontrarlo por socket
    if client_id is None and client_sock is not None:
        client_id = find_client_id_by_socket(client_sock)
        if client_id is None:
            log_debug_ia(f"No se pudo encontrar client_id para el socket", level='ERROR')
            return
    
    block_id = payload.get('block_id')
    received_hash = payload.get('hash')

    # ---> INICIO: Bloque de decodificación optimizado <---
    processed_data_b64 = payload.get('processed_data_b64')
    shape = payload.get('shape')
    dtype = payload.get('dtype')
    
    log_debug_ia(f"[DEBUG] Recibido bloque completado: block_id={block_id}", level='INFO')
    
    processed_array = None # Inicializar el array como None

    # Verificar si recibimos todos los datos necesarios para la reconstrucción
    if not (processed_data_b64 and shape and dtype):
        log_debug_ia(f"Datos de imagen Base64 incompletos para el bloque {block_id}.", level='ERROR')
    else:
        try:
            # 1. Decodificar la cadena Base64 a bytes.
            processed_bytes = base64.b64decode(processed_data_b64)
            # 2. Reconstruir el array de NumPy desde el buffer (muy rápido).
            processed_array = np.frombuffer(processed_bytes, dtype=np.dtype(dtype)).reshape(shape)
            log_debug_ia(f"[DEBUG] Array reconstruido desde Base64 para bloque {block_id}. Shape: {processed_array.shape}", level='INFO')
        except Exception as e:
            log_debug_ia(f"Error decodificando el bloque {block_id} desde Base64: {e}", level='ERROR')
            # Si hay un error, processed_array permanecerá como None
    # ---> FIN: Bloque de decodificación optimizado <---

    should_distribute = False
    should_check_completion = False

    try:
        with data_lock:
            block_found = None
            for block in image_blocks:
                if block['block_id'] == block_id:
                    block_found = block
                    break
            
            if block_found:
                # La lógica principal ahora comprueba si `processed_array` se creó con éxito
                if processed_array is not None:
                    try:
                        # Verificación de hash opcional para mejorar rendimiento
                        hash_valid = True
                        if hash_verification_enabled:
                            calculated_hash = calculate_block_hash(processed_array)
                            hash_valid = calculated_hash and received_hash and calculated_hash == received_hash
                        else:
                            log_debug_ia(f"[DEBUG] Verificación de hash deshabilitada, aceptando bloque {block_id}", level='INFO')
                        
                        if hash_valid:
                            block_found['status'] = 'completed'
                            block_found['processed_result'] = processed_array
                            block_found['completion_time'] = time.time()
                            processed_blocks[block_id] = {
                                'worker_id': client_id, 'data': processed_array,
                                'hash': received_hash, 'completion_time': time.time()
                            }
                            
                            username = client_details.get(client_id, {}).get('username', 'unknown')
                            
                            log_message(f"Bloque {block_id} procesado exitosamente por {client_id}",
                                      event_type="IMAGE_BLOCK_COMPLETED", worker_id=client_id, 
                                      ip=client_addr[0], username=username, 
                                      details={"block_id": block_id, "hash": received_hash})
                            
                            if client_id in client_details:
                                client_details[client_id]['processing'] = False
                                log_debug_ia(f"Worker {client_id} marcado como disponible", level='INFO')
                            
                            remaining_blocks = [b for b in image_blocks if b['status'] == 'pending']
                            should_distribute = len(remaining_blocks) > 0
                            should_check_completion = len(remaining_blocks) == 0
                            
                            gui_queue.put(update_counters)
                            completed_count = len([b for b in image_blocks if b['status'] == 'completed'])
                            if completed_count % image_update_frequency == 0 or completed_count == len(image_blocks):
                                gui_queue.put(lambda: display_image_preview(current_image, image_blocks))
                        else:
                            block_found['status'] = 'error'
                            error_reason = "Hash inválido"
                            log_debug_ia(f"Hash inválido para bloque {block_id}.", level='ERROR')
                            username = client_details.get(client_id, {}).get('username', 'unknown')
                            log_message(f"Hash inválido para bloque {block_id} de {client_id}.",
                                      event_type="IMAGE_BLOCK_ERROR", worker_id=client_id, 
                                      ip=client_addr[0], username=username, 
                                      details={"block_id": block_id, "error": error_reason})
                    except Exception as e:
                        stack_trace = traceback.format_exc()
                        block_found['status'] = 'error'
                        error_msg = str(e)
                        log_debug_ia(f"Error procesando datos del bloque {block_id}: {error_msg}", level='ERROR', stack_trace=stack_trace)
                        username = client_details.get(client_id, {}).get('username', 'unknown')
                        log_message(f"Error procesando datos del bloque {block_id}: {error_msg}",
                                  event_type="IMAGE_BLOCK_ERROR", worker_id=client_id,
                                  ip=client_addr[0], username=username,
                                  details={"block_id": block_id, "error": error_msg, "stack_trace": stack_trace})
                else:
                    # Este bloque se ejecuta si processed_array es None (falló la decodificación)
                    block_found['status'] = 'error'
                    log_debug_ia(f"Datos de procesamiento corruptos o faltantes para bloque {block_id}", level='ERROR')
                    username = client_details.get(client_id, {}).get('username', 'unknown')
                    log_message(f"Datos de procesamiento corruptos para bloque {block_id} de {client_id}",
                              event_type="IMAGE_BLOCK_ERROR", worker_id=client_id, 
                              ip=client_addr[0], username=username, 
                              details={"block_id": block_id, "error": "Datos corruptos o decodificación fallida"})
            else:
                log_debug_ia(f"Bloque {block_id} no encontrado en la lista de bloques", level='ERROR')
                username = client_details.get(client_id, {}).get('username', 'unknown')
                log_message(f"Bloque {block_id} no encontrado en la lista de bloques",
                          event_type="IMAGE_BLOCK_ERROR", worker_id=client_id, 
                          ip=client_addr[0], username=username, 
                          details={"block_id": block_id, "error": "Bloque no encontrado en el servidor"})
        
        # Ejecutar acciones fuera del bloque with data_lock para evitar deadlocks
        if should_distribute:
            log_debug_ia(f"Iniciando distribución de bloques restantes", level='INFO')
            distribute_blocks_to_workers()
        elif should_check_completion:
            log_debug_ia("No hay más bloques pendientes, verificando completitud", level='INFO')
            check_all_blocks_completed()
            
    except Exception as e:
        stack_trace = traceback.format_exc()
        error_msg = str(e) if e is not None else "Error desconocido (None)"
        log_debug_ia(f"[CRITICAL] Error inesperado en handle_image_block_completed: {error_msg}", level='CRITICAL', stack_trace=stack_trace)

        
def handle_image_block_error(worker_id, payload, client_addr):
    """Maneja un error en el procesamiento de un bloque de imagen y lo re-encola."""
    block_id = payload.get('block_id')
    error_message = payload.get('error', 'Error desconocido')
    
    with data_lock:
        block_found = None
        for block in image_blocks:
            if block['block_id'] == block_id:
                block_found = block
                break
        
        if block_found:
            # Registrar el error
            log_message(f"Error en bloque {block_id} por {worker_id}: {error_message}. Re-encolando...",
                        event_type="IMAGE_BLOCK_ERROR", worker_id=worker_id, 
                        ip=client_addr[0], username=client_details.get(worker_id, {}).get('username', ''), 
                        details={"block_id": block_id, "error": error_message})
            
            # Re-encolar el bloque para un nuevo intento
            block_found['status'] = 'pending'
            block_found.pop('assigned_worker', None)
            block_found.pop('error_message', None)
            block_queue.append(block_found)
            random.shuffle(block_queue) # Barajar para evitar que el mismo worker lo tome de inmediato
        
    # Actualizar la GUI y intentar distribuir de nuevo
    gui_queue.put(lambda: display_image_preview(current_image, image_blocks))
    distribute_blocks_to_workers()

def stop_image_processing():
    """Detiene el procesamiento de imagen y libera todos los workers."""
    global image_processing_active, block_queue
    
    with data_lock:
        image_processing_active = False
        block_queue.clear()
        
        # Marcar todos los workers como disponibles
        for worker_id in client_details:
            client_details[worker_id]['processing'] = False
        
        # Devolver bloques en procesamiento a pendientes
        for block in image_blocks:
            if block['status'] == 'processing':
                block['status'] = 'pending'
                block.pop('assigned_worker', None)
                block.pop('assignment_time', None)
    
    log_message("Procesamiento de imagen detenido por el usuario", event_type="processing_stopped")
    gui_queue.put(update_counters)
    if 'image_info_label' in globals() and image_info_label.winfo_exists():
        image_info_label.config(text="Procesamiento detenido por el usuario")

def check_all_blocks_completed():
    """Verifica si todos los bloques han sido procesados."""
    global image_blocks, current_image, image_processing_active
    
    if not image_blocks:
        log_debug_ia("No hay bloques para verificar", level='WARNING')
        return
    
    completed_blocks = [block for block in image_blocks if block['status'] == 'completed']
    pending_blocks = [block for block in image_blocks if block['status'] == 'pending']
    error_blocks = [block for block in image_blocks if block['status'] == 'error']
    processing_blocks = [block for block in image_blocks if block['status'] == 'processing']
    
    log_debug_ia(f"Estado de bloques - Completados: {len(completed_blocks)}, Pendientes: {len(pending_blocks)}, " +
                 f"Error: {len(error_blocks)}, Procesando: {len(processing_blocks)}", level='INFO')
    
    if len(completed_blocks) == len(image_blocks):
        image_processing_active = False
        log_debug_ia("¡Procesamiento completado! Todos los bloques han sido procesados.", level='INFO')
        log_message(f"¡Procesamiento completado! Todos los {len(image_blocks)} bloques han sido procesados.")
        
        def save_and_show():
            try:
                reconstructed = reconstruct_image_from_blocks(image_blocks, current_image.shape, image_rows, image_cols)
                if reconstructed is not None:
                    reconstructed_image = Image.fromarray(reconstructed)
                    output_path = f"imagen_reconstruida_{int(time.time())}.png"
                    reconstructed_image.save(output_path)
                    log_debug_ia(f"Imagen reconstruida guardada como: {output_path}", level='INFO')
                    log_message(f"Imagen reconstruida guardada como: {output_path}")
                    if 'image_info_label' in globals() and image_info_label.winfo_exists():
                        image_info_label.config(text=f"¡Procesamiento completado!\nImagen guardada: {output_path}")
            except Exception as e:
                log_debug_ia(f"Error guardando imagen reconstruida: {e}", level='ERROR')
                log_message(f"Error guardando imagen reconstruida: {e}")
        
        # Ejecutar en el hilo principal para evitar problemas
        gui_queue.put(save_and_show)
    else:
        # Verificar bloques que llevan mucho tiempo en procesamiento
        current_time = time.time()
        with data_lock:
            for block in processing_blocks:
                if 'assignment_time' in block and (current_time - block['assignment_time']) > 30:  # 30 segundos timeout
                    log_debug_ia(f"Bloque {block['block_id']} timeout, reasignando", level='WARNING')
                    block['status'] = 'pending'
                    block.pop('assigned_worker', None)
                    block.pop('assignment_time', None)
                    block_queue.append(block)
            
            # Si hay bloques pendientes o con timeout, intentar distribuirlos
            if pending_blocks or block_queue:
                distribute_blocks_to_workers()

# --- Constantes Configurables ---
HIGHLIGHT_DURATION_MS = 2000  # Duración del resaltado en milisegundos

# --- Configuración del Servidor ---
HOST = '0.0.0.0'  # Cambiar a '0.0.0.0' para escuchar en todas las interfaces si es necesario
PORT = 65432          # Puerto de escucha. Asegúrate de que no esté en uso.
BUFFER_SIZE = 4096    # Tamaño del búfer de recepción

# --- Variables globales para la GUI y el estado del servidor ---
clients = {}  # Diccionario para almacenar {client_id: socket_objeto}
client_details = {} # {client_id: {"username": "user", "address": (ip, port)}}
server_socket = None
running = False
server_thread = None

# Widgets globales de la GUI
root = None
start_button = None
stop_button = None
log_table = None
status_label = None
bd_status_label = None

# Diccionario para llevar el conteo de paquetes enviados por sesión
paquetes_por_sesion = collections.defaultdict(int)

# --- Variables globales para el procesamiento de imágenes ---
current_image = None
image_blocks = []
image_rows = 0
image_cols = 0
image_processing_active = False
block_queue = []  # Cola de bloques pendientes para distribuir
processed_blocks = {}  # Diccionario de bloques procesados
image_preview_window = None
DEFAULT_IMAGE_PATH = "Pintura_GigaPixel.png"
image_info_label = None
image_block_counter_label = None
main_block_counter_label = None
performance_label = None
hash_verification_enabled = True  # Control para habilitar/deshabilitar verificación de hash
image_update_frequency = 20  # Frecuencia de actualización de imagen (cada N bloques)

# --- Concurrencia y GUI Thread-Safe ---
gui_queue = queue.Queue()
data_lock = RLock() # Usar RLock para permitir que el mismo hilo adquiera el lock varias veces
gui_data_map = {}
last_processed_log_id = 0

def update_counters():
    """Función global para actualizar los contadores en ambas GUIs."""
    total_blocks = len(image_blocks) if image_blocks else 0
    completed_blocks = len([b for b in image_blocks if b['status'] == 'completed']) if image_blocks else 0
    processing_blocks = len([b for b in image_blocks if b['status'] == 'processing']) if image_blocks else 0
    pending_blocks = len([b for b in image_blocks if b['status'] == 'pending']) if image_blocks else 0
    
    # Mostrar bloques recibidos vs total con información detallada
    status_text = f"Bloques: {completed_blocks}/{total_blocks}"
    if pending_blocks > 0:
        status_text += f" (Pendientes: {pending_blocks})"
    if processing_blocks > 0:
        status_text += f" (Procesando: {processing_blocks})"
    
    if 'image_block_counter_label' in globals() and image_block_counter_label and image_block_counter_label.winfo_exists():
        image_block_counter_label.config(text=f"Procesados: {completed_blocks}/{total_blocks}")
    if 'image_pending_label' in globals() and image_pending_label and image_pending_label.winfo_exists():
        image_pending_label.config(text=f"Pendientes: {pending_blocks}")
    if 'image_processing_label' in globals() and image_processing_label and image_processing_label.winfo_exists():
        image_processing_label.config(text=f"Procesando: {processing_blocks}")
    
    if 'main_block_counter_label' in globals() and main_block_counter_label and main_block_counter_label.winfo_exists():
        main_block_counter_label.config(text=status_text)
    
    # Actualizar indicador de rendimiento
    if 'performance_label' in globals() and performance_label and performance_label.winfo_exists():
        if total_blocks > 0:
            completion_percentage = (completed_blocks / total_blocks) * 100
            if completion_percentage >= 80:
                performance_label.config(text=f"Rendimiento: Excelente ({completion_percentage:.1f}%)", fg="green")
            elif completion_percentage >= 50:
                performance_label.config(text=f"Rendimiento: Bueno ({completion_percentage:.1f}%)", fg="orange")
            else:
                performance_label.config(text=f"Rendimiento: En progreso ({completion_percentage:.1f}%)", fg="blue")
        else:
            performance_label.config(text="Rendimiento: Esperando", fg="gray")

def formatear_fila_log(row):
    """Convierte un registro de log en una fila para la tabla de la GUI."""
    timestamp, event_type, worker_id, ip, username, details, performance_metrics = row
    detalles = json.loads(details) if details else {}
    metricas = json.loads(performance_metrics) if performance_metrics else {}
    # Iconos claros y diferenciados
    icon_login = '✅' if event_type == 'login_success' else ''
    icon_paquete = f"📦 {detalles.get('n_paquetes', '')}" if event_type.startswith('BLK') else ''
    icon_fallo = '❌' if 'fail' in event_type or 'error' in event_type.lower() else ''
    icon_desconexion = '🔌' if event_type in ['logout', 'STAT04', 'client_disconnected'] else ''
    return [ip, username, icon_login, icon_paquete, icon_fallo, icon_desconexion, timestamp, event_type, worker_id, detalles]

def highlight_row(iid):
    """Aplica el tag de resaltado a una fila y programa su eliminación."""
    if log_table.exists(iid):
        log_table.item(iid, tags=('highlight',))
        root.after(HIGHLIGHT_DURATION_MS, lambda i=iid: log_table.item(i, tags=()))

def refrescar_tabla():
    """Actualiza la tabla de logs de forma inteligente, procesando solo los nuevos registros."""
    global last_processed_log_id, gui_data_map

    try:
        conn = sqlite3.connect('logs_red.db')
        conn.row_factory = sqlite3.Row
        c = conn.cursor()
        # Obtener el total de bloques completados por cada worker (histórico)
        c.execute("SELECT worker_id, COUNT(*) as total FROM process_logs WHERE event_type = 'IMAGE_BLOCK_COMPLETED' GROUP BY worker_id")
        all_completed = {row['worker_id']: row['total'] for row in c.fetchall()}
        # Obtener nuevos logs
        c.execute("SELECT * FROM process_logs WHERE id > ? ORDER BY id ASC", (last_processed_log_id,))
        new_logs = c.fetchall()
        conn.close()

        if not new_logs:
            # Aun así, actualizar los contadores de paquetes en la tabla
            for worker_id, count in all_completed.items():
                if worker_id in gui_data_map:
                    gui_data_map[worker_id]['packets'] = count
            return

        modified_iids = set()

        for log in new_logs:
            worker_id = log['worker_id']
            event_type = log['event_type']
            iid = None
            
            if worker_id:
                iid = worker_id
                if worker_id not in gui_data_map:
                    gui_data_map[worker_id] = collections.defaultdict(int)
                    gui_data_map[worker_id].update({
                        'ip': log['ip'], 'username': log['username'], 'team_name': '', 'status': 'Conectado',
                        'last_event_time': log['timestamp'], 'details': log['details']
                    })

                session = gui_data_map[worker_id]
                session['last_event_time'] = log['timestamp']
                session['details'] = log['details']

                if event_type == 'login_success':
                    detalles = json.loads(log['details']) if log['details'] else {}
                    session['team_name'] = detalles.get('team_name', log['username'])
                    session['status'] = 'Conectado'
                elif event_type == 'IMAGE_BLOCK_COMPLETED':
                    session['packets'] += 1
                    session['status'] = 'Conectado'
                elif event_type == 'IMAGE_BLOCK_PROCESSING':
                    session['status'] = 'Procesando'
                elif 'error' in event_type.lower() or 'fail' in event_type.lower():
                    session['errors'] += 1
                    session['status'] = 'Error'
                elif event_type in ['logout', 'client_disconnected']:
                    session['status'] = 'Desconectado'

            elif event_type == 'login_failure':
                iid = f"failed-{log['ip']}-{log['username']}"
                if iid not in gui_data_map:
                    gui_data_map[iid] = collections.defaultdict(int)
                    gui_data_map[iid].update({
                        'ip': log['ip'], 'username': log['username'], 'status': 'Login Fallido'
                    })
                gui_data_map[iid]['errors'] += 1
                gui_data_map[iid]['last_event_time'] = log['timestamp']
                gui_data_map[iid]['details'] = log['details']

            if iid:
                modified_iids.add(iid)
        
        # Actualizar la tabla para cada ID modificado
        for iid in modified_iids:
            data = gui_data_map.get(iid)
            if not data: continue
            
            values = []
            if data['status'] == 'Login Fallido':
                values = [
                    data['ip'], data['username'], '', '', f"❌ {data['errors']}", '',
                    data['last_event_time'], 'Login Fallido', 'N/A', data.get('details', '{}')
                ]
            else:
                display_name = data.get('team_name') or data['username']
                values = [
                    data['ip'], display_name,
                    '✅' if data['status'] != 'Desconectado' else '',
                    f"📦 {data['packets']}" if data['packets'] > 0 else '',
                    f"❌ {data['errors']}" if data['errors'] > 0 else '', 
                    '🔌' if data['status'] == 'Desconectado' else '',
                    data['last_event_time'], data['status'], iid, data.get('details', '{}')
                ]
            
            if log_table.exists(iid):
                log_table.item(iid, values=values)
            else:
                log_table.insert('', 0, iid=iid, values=values)
            
            highlight_row(iid)

        last_processed_log_id = new_logs[-1]['id']
        if bd_status_label and bd_status_label.winfo_exists():
            bd_status_label.config(text=f'Registros: {contar_registros_bd()}')

        # En refrescar_tabla, al procesar logs:
        # Usar un contador de bloques completados por worker basado en logs IMAGE_BLOCK_COMPLETED
        completed_blocks_by_worker = collections.defaultdict(int)
        for log in new_logs:
            if log['event_type'] == 'IMAGE_BLOCK_COMPLETED' and log['worker_id']:
                completed_blocks_by_worker[log['worker_id']] += 1
        # Actualizar el valor en gui_data_map
        for worker_id, count in completed_blocks_by_worker.items():
            if worker_id in gui_data_map:
                gui_data_map[worker_id]['packets'] = count
        # Mostrar total general en el label principal
        total_completed = sum(completed_blocks_by_worker.values())
        if 'main_block_counter_label' in globals() and main_block_counter_label and main_block_counter_label.winfo_exists():
            main_block_counter_label.config(text=f"Total bloques completados: {total_completed}")

    except Exception as e:
        print(f"Error en refrescar_tabla: {e}")
    finally:
        if root and root.winfo_exists():
            root.after(4000, refrescar_tabla)  # Refrescar tabla cada 4 segundos

# Definir las cabeceras de la tabla
cabeceras = ['IP', 'Team', 'Login', 'Paquetes', 'Fallos', 'Desconexión', 'Timestamp', 'Tipo', 'Worker ID', 'Detalles']

def contar_registros_bd():
    """Cuenta los registros en las diferentes tablas."""
    conn = sqlite3.connect('logs_red.db')
    c = conn.cursor()
    
    c.execute('SELECT COUNT(*) FROM teams')
    teams_count = c.fetchone()[0]
    
    c.execute('SELECT COUNT(*) FROM process_logs')
    process_count = c.fetchone()[0]
    
    c.execute('SELECT COUNT(*) FROM ia_debug_logs')
    ia_count = c.fetchone()[0]
    
    conn.close()
    return f"Teams: {teams_count} | Procesos: {process_count} | IA Logs: {ia_count}"

def borrar_logs_proceso():
    """Borra SOLO los logs de proceso, manteniendo la información crítica."""
    if messagebox.askyesno('Confirmar', '¿Seguro que deseas borrar los logs de proceso?\nLa información de equipos se mantendrá intacta.'):
        conn = sqlite3.connect('logs_red.db')
        c = conn.cursor()
        c.execute('DELETE FROM process_logs')
        conn.commit()
        conn.close()
        log_debug_ia("Logs de proceso borrados por solicitud del usuario", level='INFO')
        messagebox.showinfo('Logs', 'Logs de proceso borrados exitosamente.')
        
def insert_log(event_type, worker_id, ip, username, details, performance_metrics):
    """Inserta un evento de log en la tabla de logs de proceso."""
    conn = sqlite3.connect('logs_red.db')
    c = conn.cursor()
    c.execute('''
        INSERT INTO process_logs (event_type, worker_id, ip, username, details, performance_metrics)
        VALUES (?, ?, ?, ?, ?, ?)
    ''', (event_type, worker_id, ip, username, json.dumps(details), json.dumps(performance_metrics)))
    conn.commit()
    conn.close()

def log_debug_ia(message, level='INFO', stack_trace=None):
    """Registra un mensaje en el log de depuración de la IA con más contexto."""
    try:
        frame = currentframe().f_back
        frameinfo = getframeinfo(frame)
        conn = sqlite3.connect('logs_red.db')
        c = conn.cursor()
        c.execute('''
            INSERT INTO ia_debug_logs 
            (source_file, function_name, line_number, log_level, message, stack_trace)
            VALUES (?, ?, ?, ?, ?, ?)
        ''', (
            frameinfo.filename.split('/')[-1],
            frameinfo.function,
            frameinfo.lineno,
            level,
            message,
            stack_trace or ""
        ))
        conn.commit()
        conn.close()
    except Exception as e:
        print(f"ERROR en log_debug_ia: {e}")

def get_recent_logs(limit=100):
    """Obtiene los logs más recientes de proceso para mostrar en la tabla de la GUI."""
    conn = sqlite3.connect('logs_red.db')
    c = conn.cursor()
    c.execute('''
        SELECT timestamp, event_type, worker_id, ip, username, details, performance_metrics
        FROM process_logs
        ORDER BY id DESC
        LIMIT ?
    ''', (limit,))
    rows = c.fetchall()
    conn.close()
    return rows

def init_db():
    """Inicializa la base de datos SQLite3 y sus tablas."""
    conn = sqlite3.connect('logs_red.db')
    c = conn.cursor()
    
    try:
        # Intentar eliminar la tabla ia_debug_logs si existe (para actualizarla)
        c.execute('DROP TABLE IF EXISTS ia_debug_logs')
        
        # 1. Tabla de equipos (CRÍTICA - NO BORRAR)
        c.execute('''
            CREATE TABLE IF NOT EXISTS teams (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                correo TEXT UNIQUE NOT NULL,
                team_name TEXT NOT NULL,
                cedula_i TEXT NOT NULL,
                nombre_i TEXT NOT NULL,
                cedula_ii TEXT,
                nombre_ii TEXT,
                hash_md5 TEXT NOT NULL,
                created_at TEXT DEFAULT (datetime('now', 'localtime'))
            )
        ''')
        
        # 2. Tabla de logs de procesos (Se puede limpiar desde GUI)
        c.execute('''
            CREATE TABLE IF NOT EXISTS process_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT DEFAULT (datetime('now', 'localtime')),
                event_type TEXT,
                worker_id TEXT,
                ip TEXT,
                username TEXT,
                details TEXT,
                performance_metrics TEXT
            )
        ''')
        
        # 3. Tabla de logs de depuración para IA (Histórico incremental)
        c.execute('''
            CREATE TABLE IF NOT EXISTS ia_debug_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp TEXT DEFAULT (datetime('now', 'localtime')),
                source_file TEXT,
                function_name TEXT,
                line_number INTEGER,
                log_level TEXT,
                message TEXT,
                stack_trace TEXT
            )
        ''')
        
        conn.commit()
        print("Base de datos inicializada correctamente")
    except Exception as e:
        print(f"Error inicializando la base de datos: {e}")
    finally:
        conn.close()

def borrar_bd():
    if messagebox.askyesno('Confirmar', '¿Seguro que deseas borrar los logs de proceso?\nLa información de equipos se mantendrá intacta.'):
        conn = sqlite3.connect('logs_red.db')
        c = conn.cursor()
        c.execute('DELETE FROM process_logs')
        c.execute('DELETE FROM ia_debug_logs')
        conn.commit()
        conn.close()
        log_debug_ia("Logs de proceso borrados por solicitud del usuario", level='INFO')
        messagebox.showinfo('BD', 'Logs de proceso borrados exitosamente.')
        refrescar_tabla()  # Refrescar la tabla para que se vea limpia

def main_gui():
    global root, start_button, stop_button, log_table, status_label, bd_status_label, \
           image_info_label, image_block_counter_label, main_block_counter_label
    root = tk.Tk()
    root.title('Orquestador (Servidor Maestro) - RED')
    root.geometry('1100x600')

    # Frame de controles
    control_frame = tk.Frame(root)
    control_frame.pack(fill=tk.X, pady=5)

    # Primera línea de controles
    controls_row1 = tk.Frame(control_frame)
    controls_row1.pack(fill=tk.X)
    # Segunda línea de controles
    controls_row2 = tk.Frame(control_frame)
    controls_row2.pack(fill=tk.X)

    start_button = tk.Button(controls_row1, text='Iniciar Servidor', command=lambda: iniciar_servidor_desde_gui())
    start_button.pack(side=tk.LEFT, padx=5)
    stop_button = tk.Button(controls_row1, text='Detener Servidor', command=lambda: detener_servidor_desde_gui(), state=tk.DISABLED)
    stop_button.pack(side=tk.LEFT, padx=5)
    image_button = tk.Button(controls_row1, text='Gestión de Imágenes', command=create_image_management_window)
    image_button.pack(side=tk.LEFT, padx=5)
    borrar_button = tk.Button(controls_row1, text='Borrar BD', command=borrar_bd)
    borrar_button.pack(side=tk.LEFT, padx=5)
    refresh_table_button = tk.Button(controls_row1, text='Refrescar Tabla', command=refrescar_tabla)
    refresh_table_button.pack(side=tk.LEFT, padx=5)

    # Segunda línea: checkbox logs, labels de estado y contadores
    global logs_enabled_var
    logs_enabled_var = tk.BooleanVar(value=True)
    def toggle_logs_enabled():
        global logs_enabled
        logs_enabled = logs_enabled_var.get()
        status = "HABILITADOS" if logs_enabled else "DESHABILITADOS"
        if status_label and status_label.winfo_exists():
            status_label.config(text=f"Logs {status}")
    logs_enabled = True
    logs_checkbox = tk.Checkbutton(controls_row2, text="Guardar logs en BD (desactiva para máxima velocidad)",
                                   variable=logs_enabled_var, command=toggle_logs_enabled)
    logs_checkbox.pack(side=tk.LEFT, padx=5)
    bd_status_label = tk.Label(controls_row2, text='Registros: 0')
    bd_status_label.pack(side=tk.LEFT, padx=10)
    global main_block_counter_label
    main_block_counter_label = tk.Label(controls_row2, text='Bloques: -')
    main_block_counter_label.pack(side=tk.LEFT, padx=10)

    # Tabla de logs
    table_frame = tk.Frame(root)
    table_frame.pack(fill=tk.BOTH, expand=True, padx=10, pady=5)

    columns = cabeceras
    log_table = ttk.Treeview(table_frame, columns=columns, show='headings', height=20)
    for col in columns:
        log_table.heading(col, text=col)
        log_table.column(col, width=110, anchor='center')
    
    # Configurar el tag para resaltar
    log_table.tag_configure('highlight', background='#595959')

    log_table.pack(side=tk.LEFT, fill=tk.BOTH, expand=True)

    # Scrollbars
    vsb = ttk.Scrollbar(table_frame, orient="vertical", command=log_table.yview)
    vsb.pack(side=tk.RIGHT, fill=tk.Y)
    log_table.configure(yscrollcommand=vsb.set)

    hsb = ttk.Scrollbar(root, orient="horizontal", command=log_table.xview)
    hsb.pack(fill=tk.X)
    log_table.configure(xscrollcommand=hsb.set)

    # Barra de estado
    status_label = tk.Label(root, text='Listo', bd=1, relief=tk.SUNKEN, anchor=tk.W)
    status_label.pack(fill=tk.X, side=tk.BOTTOM)

    # Procesador de la cola de la GUI - OPTIMIZADO
    def process_gui_queue():
        try:
            # Procesar máximo 5 callbacks por ciclo para evitar bloqueos
            processed = 0
            max_per_cycle = 5
            while processed < max_per_cycle:
                try:
                    callback = gui_queue.get_nowait()
                    callback()
                    processed += 1
                except queue.Empty:
                    break
        except Exception as e:
            log_debug_ia(f"Error en process_gui_queue: {e}", level='ERROR')
        finally:
            # Reducir frecuencia de procesamiento para mayor fluidez
            root.after(50, process_gui_queue)

    # Evento doble clic en fila
    def on_row_double_click(event):
        if not log_table.selection(): return
        item = log_table.selection()[0]
        fila = log_table.item(item)['values']
        worker_id = fila[8]
        status = fila[7]

        if status == 'Login Fallido':
            ip = fila[0]
            username = fila[1]
            log_debug_ia(f"Doble clic en IP/User con fallos: {ip}/{username}. Obteniendo historial.")
            conn = sqlite3.connect('logs_red.db')
            c = conn.cursor()
            c.execute("SELECT timestamp, details FROM logs WHERE event_type = 'login_failure' AND ip = ? AND username = ? ORDER BY timestamp ASC", (ip, username))
            historial = c.fetchall()
            conn.close()

            info_str = f"Historial de Intentos Fallidos\nIP: {ip}\nTeam: '{username}'\n"
            info_str += "="*50 + "\n"
            for timestamp, details in historial:
                info_str += f" - Intento a las: {timestamp}\n"
            
            messagebox.showinfo(f"Detalle de Fallos - {ip}/{username}", info_str)
        
        else: # Es una sesión normal
            log_debug_ia(f"Doble clic en worker_id: {worker_id}. Obteniendo historial de sesión.")
            conn = sqlite3.connect('logs_red.db')
            c = conn.cursor()
            c.execute("SELECT timestamp, event_type, details FROM logs WHERE worker_id = ? ORDER BY timestamp ASC", (worker_id,))
            historial = c.fetchall()
            conn.close()

            info_str = f"Historial de Sesión para Worker: {worker_id}\n"
            info_str += "="*50 + "\n"
            for timestamp, event_type, details in historial:
                details_dict = json.loads(details)
                info_str += f"[{timestamp}] - {event_type}\n"
                for k, v in details_dict.items():
                    info_str += f"  - {k}: {v}\n"
                info_str += "\n"
            
            modal = tk.Toplevel(root)
            modal.title(f"Detalle de Sesión - {worker_id}")
            modal.geometry("800x600")
            text_area = scrolledtext.ScrolledText(modal, wrap=tk.WORD)
            text_area.insert(tk.END, info_str)
            text_area.config(state=tk.DISABLED)
            text_area.pack(expand=True, fill=tk.BOTH)

    refrescar_tabla()

    # Iniciar el procesador de la cola de la GUI
    root.after(100, process_gui_queue)

    # Manejar cierre de ventana
    def on_closing():
        if running:
            stop_server()
        root.destroy()
    root.protocol("WM_DELETE_WINDOW", on_closing)

    root.mainloop()

# Actualizar funciones de control desde la GUI

def iniciar_servidor_desde_gui():
    global server_thread, running
    if running:
        return
    def run_server():
        start_server()
    server_thread = threading.Thread(target=run_server, daemon=True)
    server_thread.start()
    start_button.config(state=tk.DISABLED)
    stop_button.config(state=tk.NORMAL)
    status_label.config(text='Servidor iniciado')

def detener_servidor_desde_gui():
    global running
    if not running:
        return
    stop_server()
    start_button.config(state=tk.NORMAL)
    stop_button.config(state=tk.DISABLED)
    status_label.config(text='Servidor detenido')

def handle_client_logout(client_id, client_addr):
    """Maneja la desconexión voluntaria de un worker."""
    with data_lock:
        # Liberar bloques asignados
        for block in image_blocks:
            if block.get('assigned_worker') == client_id and block['status'] == 'processing':
                block['status'] = 'pending'
                block.pop('assigned_worker', None)
                block.pop('assignment_time', None)
                block_queue.append(block)
        # Eliminar de los diccionarios
        clients.pop(client_id, None)
        client_details.pop(client_id, None)
        log_message(f"Cliente {client_id} desconectado por logout.",
                    event_type="logout",
                    worker_id=client_id,
                    ip=client_addr[0])
    # Intentar redistribuir bloques
    if image_processing_active and block_queue:
        distribute_blocks_to_workers()

# --- Ejecutar la GUI ---
if __name__ == "__main__":
    init_db()
    init_debug_db()
    init_teams_db()
    load_teams_from_csv()
    main_gui()
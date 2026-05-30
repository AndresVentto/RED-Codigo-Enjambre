# Proyecto RED - Entrega Final
# Equipo: Código Enjambre 
# Participante 1: Andrés Vento, C.I. 30.468.066
# Participante 2: Lucia Spina, C.I. 30.871.648

import socket
import threading
import json
import time
import tkinter as tk
from tkinter import scrolledtext, messagebox, PhotoImage
import random
import sqlite3
from inspect import currentframe, getframeinfo
import hashlib
from PIL import Image, ImageTk
import numpy as np
import base64 # <--- Importación añadida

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

# --- Funciones de Autenticación por Equipos ---
def calculate_md5_hash(correo, cedula_i, cedula_ii=""):
    """Calcula el hash MD5 para la autenticación del equipo."""
    try:
        string_to_hash = correo + cedula_i + cedula_ii
        hash_md5 = hashlib.md5(string_to_hash.encode('utf-8')).hexdigest()
        log_debug_ia(f"Hash MD5 calculado para {correo}: {hash_md5}")
        return hash_md5
    except Exception as e:
        log_debug_ia(f"Error calculando hash MD5: {e}", level='ERROR')
        return None

def validate_team_data(correo, cedula_i, cedula_ii=""):
    """Valida que los datos del equipo sean correctos antes de enviar."""
    if not correo or not correo.strip():
        return False, "El correo electrónico es obligatorio"
    if not cedula_i or not cedula_i.strip():
        return False, "La cédula del participante I es obligatoria"
    if '@' not in correo or '.' not in correo:
        return False, "Formato de correo electrónico inválido"
    if not cedula_i.isdigit():
        return False, "La cédula del participante I debe ser numérica"
    if cedula_ii and not cedula_ii.isdigit():
        return False, "La cédula del participante II debe ser numérica"
    return True, "Datos válidos"

# --- Funciones de Procesamiento de Imágenes ---
def reverse_bit_shift_algorithm(image_block):
    """Revierte el algoritmo de desplazamiento de bits."""
    try:
        block = image_block.astype(np.uint8)
        for channel in range(3):
            shifted = np.right_shift(block[:, :, channel], 1)
            rotated = np.bitwise_or(shifted, np.left_shift(block[:, :, channel], 7))
            block[:, :, channel] = rotated
        return block
    except Exception as e:
        log_debug_ia(f"Error revirtiendo algoritmo de bits: {e}", level='ERROR')
        return image_block

def calculate_block_hash(block_data):
    """Calcula el hash personalizado de un bloque de imagen."""
    try:
        block_bytes = block_data.tobytes()
        return hashlib.md5(block_bytes).hexdigest()
    except Exception as e:
        log_debug_ia(f"Error calculando hash del bloque: {e}", level='ERROR')
        return None

def process_image_block(block_data):
    """Procesa un bloque de imagen recibido del servidor."""
    try:
        # La conversión de lista a array ahora se hace en `process_image_block_task`
        processed_array = reverse_bit_shift_algorithm(block_data)
        result_hash = calculate_block_hash(processed_array)
        return processed_array, result_hash
    except Exception as e:
        log_debug_ia(f"Error procesando bloque de imagen: {e}", level='ERROR')
        return None, None

# --- Configuración del Cliente ---
DEFAULT_SERVER_HOST = '192.168.56.1'
SERVER_PORT = 65432
BUFFER_SIZE = 8192 # Aumentado para payloads de Base64 más grandes

# --- Credenciales de Equipos de Prueba ---
TEAMS = {
    "EMDteam": ("jesusalfonzo.code@gmail.com", "29992391", "31085954", "f9ef23bff1c5c845809d0da7cf8873f8"),
    "Pythoneadores": ("javieralejandrot09az@gmail.com", "30619646", "30565715", "1ee5c623873f0e1fd30f180466ac44c2"),
    "Stitch": ("ronaldortega490@gmail.com", "29922108", "31047342", "4f7b29eb0df033982906afd4ef46a67f"),
    "DMC5": ("gabriel1511mendoza@gmail.com", "29675720", "30309142", "4c85a69ac8cfb10fd91f725e32e686a3"),
    "Balatrines": ("juanmalave.itjo@gmail.com", "29583942", "29922023", "9e12a4c432ced4597076fb382212bc37"),
    "Código Enjambre": ("andresvento2004@gmail.com", "30468066", "30871648", "2fbdb2fee426470ed6cd336eb5212d28")
}
DEFAULT_TEAM = "Código Enjambre"

# --- Variables globales del cliente ---
client_socket = None
client_id = None
connected = False
sending_messages_thread = None
is_processing_block = False
app_gui = None # Referencia a la GUI

# --- Lógica de logging (WorkerLogger) ---
import json as _json_workerlogger
from datetime import datetime as _datetime_workerlogger

class WorkerLogger:
    def __init__(self, db_path='logs_workers.db'):
        self.db_path = db_path
        self.init_worker_db()
    
    def init_worker_db(self):
        try:
            conn = sqlite3.connect(self.db_path)
            c = conn.cursor()
            c.execute('''CREATE TABLE IF NOT EXISTS worker_logs (id INTEGER PRIMARY KEY, timestamp TEXT, worker_id TEXT, event_type TEXT, message TEXT, details TEXT, block_id TEXT, processing_time REAL, data_size INTEGER, hash_original TEXT, hash_processed TEXT, status TEXT, error_message TEXT)''')
            c.execute('''CREATE TABLE IF NOT EXISTS worker_metrics (id INTEGER PRIMARY KEY, timestamp TEXT, worker_id TEXT, block_id TEXT, start_time REAL, end_time REAL, processing_time REAL, data_size_bytes INTEGER, hash_verification_time REAL, network_send_time REAL)''')
            c.execute('''CREATE TABLE IF NOT EXISTS connection_events (id INTEGER PRIMARY KEY, timestamp TEXT, worker_id TEXT, event_type TEXT, server_ip TEXT, server_port INTEGER, team_name TEXT, username TEXT, status TEXT, error_message TEXT)''')
            conn.commit()
            conn.close()
        except Exception as e:
            print(f"Error inicializando base de datos de workers: {e}")

    def log_event(self, worker_id, event_type, message, details=None, block_id=None, processing_time=None, data_size=None, hash_original=None, hash_processed=None, status=None, error_message=None):
        try:
            conn = sqlite3.connect(self.db_path)
            c = conn.cursor()
            c.execute('''INSERT INTO worker_logs (timestamp, worker_id, event_type, message, details, block_id, processing_time, data_size, hash_original, hash_processed, status, error_message) VALUES (datetime('now', 'localtime'), ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)''', (worker_id, event_type, message, _json_workerlogger.dumps(details) if details else None, block_id, processing_time, data_size, hash_original, hash_processed, status, error_message))
            conn.commit()
            conn.close()
        except Exception as e:
            print(f"Error registrando log de worker: {e}")

    def log_processing_metrics(self, worker_id, block_id, start_time, end_time, data_size_bytes, hash_verification_time=None, network_send_time=None):
        try:
            conn = sqlite3.connect(self.db_path)
            c = conn.cursor()
            c.execute('''INSERT INTO worker_metrics (timestamp, worker_id, block_id, start_time, end_time, processing_time, data_size_bytes, hash_verification_time, network_send_time) VALUES (datetime('now', 'localtime'), ?, ?, ?, ?, ?, ?, ?, ?)''', (worker_id, block_id, start_time, end_time, end_time - start_time, data_size_bytes, hash_verification_time, network_send_time))
            conn.commit()
            conn.close()
        except Exception as e:
            print(f"Error registrando métricas: {e}")

worker_logger = WorkerLogger()

# --- GUI Class ---
class WorkerNodeGUI:
    def __init__(self, root):
        self.root = root
        
        # Paleta de colores
        self.COLORS = {
            'bg_main': '#282c34',
            'bg_frame': '#21252b',
            'bg_entry': '#3d4450',
            'text': "#caced5",
            'text_header': "#eac554",
            'text_light': '#e6e6e6',
            'button': "#258035",
            'button_hover': "#82af60",
            'button_danger': "#9f3a42",
            'button_danger_hover': '#ea7a83',
            'status_connected': '#98c379',
            'status_disconnected': '#e06c75',
            'border': '#181a1f'
        }

        self._configure_window()
        self._create_widgets()
        self.load_team(DEFAULT_TEAM)
        self.update_status_labels()

    def _configure_window(self):
        self.root.title("Nodo Trabajador - Sistema RED")
        self.root.geometry("800x700")
        self.root.configure(bg=self.COLORS['bg_main'])
        self.root.protocol("WM_DELETE_WINDOW", on_closing)

    def _create_widgets(self):
        # --- Header con Logo y Título ---
        header_frame = tk.Frame(self.root, bg=self.COLORS['bg_frame'])
        header_frame.pack(fill=tk.X, padx=10, pady=(10, 5))

        try:
            # IMPORTANTE: Coloca tu logo como 'logo.png' en la misma carpeta del script
            logo_img = Image.open("logo.png")
            logo_img = logo_img.resize((90, 89), Image.Resampling.LANCZOS)
            self.logo_photo = ImageTk.PhotoImage(logo_img)
            logo_label = tk.Label(header_frame, image=self.logo_photo, bg=self.COLORS['bg_frame'])
            logo_label.pack(side=tk.LEFT, padx=10, pady=5)
        except FileNotFoundError:
            # --- CAMBIO CLAVE ---
            # Se imprime en consola en lugar de usar self.log_message,
            # ya que el área de log aún no ha sido creada en este punto.
            print("ADVERTENCIA: No se encontró 'logo.png'. El logo no será mostrado.")
        except Exception as e:
            # --- CAMBIO CLAVE ---
            # También se imprime cualquier otro error en la consola.
            print(f"Error al cargar el logo: {e}")

        tk.Label(header_frame, text="Team: Código Enjambre 🐝⚡", font=("Arial", 20, "bold"), bg=self.COLORS['bg_frame'], fg=self.COLORS['text_header']).pack(side=tk.LEFT, padx=10)
        
        # Frame de Controles
        control_frame = tk.LabelFrame(self.root, text="Configuración y Autenticación", bg=self.COLORS['bg_frame'], fg=self.COLORS['text'], padx=10, pady=10, font=("Arial", 10))
        control_frame.pack(padx=10, pady=5, fill=tk.X)
        
        # --- Fila de Configuración de Red ---
        tk.Label(control_frame, text="IP del Servidor:", bg=self.COLORS['bg_frame'], fg=self.COLORS['text']).grid(row=0, column=0, padx=5, pady=5, sticky="w")
        self.server_ip_entry = tk.Entry(control_frame, width=35, bg=self.COLORS['bg_entry'], fg=self.COLORS['text_light'], insertbackground=self.COLORS['text_light'], relief=tk.FLAT)
        self.server_ip_entry.grid(row=0, column=1, padx=5, pady=5, sticky="w")
        self.server_ip_entry.insert(0, DEFAULT_SERVER_HOST)

        # --- Fila de Autenticación ---
        tk.Label(control_frame, text="Correo Electrónico:", bg=self.COLORS['bg_frame'], fg=self.COLORS['text']).grid(row=1, column=0, padx=5, pady=5, sticky="w")
        self.correo_entry = tk.Entry(control_frame, width=35, bg=self.COLORS['bg_entry'], fg=self.COLORS['text_light'], insertbackground=self.COLORS['text_light'], relief=tk.FLAT)
        self.correo_entry.grid(row=1, column=1, padx=5, pady=5, sticky="w")

        tk.Label(control_frame, text="Cédula Participante I:", bg=self.COLORS['bg_frame'], fg=self.COLORS['text']).grid(row=2, column=0, padx=5, pady=5, sticky="w")
        self.cedula_i_entry = tk.Entry(control_frame, width=35, bg=self.COLORS['bg_entry'], fg=self.COLORS['text_light'], insertbackground=self.COLORS['text_light'], relief=tk.FLAT)
        self.cedula_i_entry.grid(row=2, column=1, padx=5, pady=5, sticky="w")

        tk.Label(control_frame, text="Cédula Participante II:", bg=self.COLORS['bg_frame'], fg=self.COLORS['text']).grid(row=3, column=0, padx=5, pady=5, sticky="w")
        self.cedula_ii_entry = tk.Entry(control_frame, width=35, bg=self.COLORS['bg_entry'], fg=self.COLORS['text_light'], insertbackground=self.COLORS['text_light'], relief=tk.FLAT)
        self.cedula_ii_entry.grid(row=3, column=1, padx=5, pady=5, sticky="w")
        
        self.calcular_button = tk.Button(control_frame, text="Calcular Hash", command=self.calculate_hash_gui, bg=self.COLORS['button'], fg="white", relief=tk.FLAT, font=("Arial", 9, "bold"))
        self.calcular_button.grid(row=3, column=2, padx=5, pady=5, sticky="w")

        tk.Label(control_frame, text="Hash MD5:", bg=self.COLORS['bg_frame'], fg=self.COLORS['text']).grid(row=4, column=0, padx=5, pady=5, sticky="w")
        self.hash_entry = tk.Entry(control_frame, width=35, state='readonly', readonlybackground=self.COLORS['bg_entry'], fg=self.COLORS['text_light'], relief=tk.FLAT)
        self.hash_entry.grid(row=4, column=1, columnspan=2, padx=5, pady=5, sticky="w")

        # --- Botones de Conexión ---
        button_frame = tk.Frame(control_frame, bg=self.COLORS['bg_frame'])
        button_frame.grid(row=5, column=0, columnspan=3, pady=10, sticky="w")

        self.connect_button = tk.Button(button_frame, text="Conectar", command=connect_to_server_threaded, bg=self.COLORS['button'], fg="white", relief=tk.FLAT, font=("Arial", 10, "bold"), width=12)
        self.connect_button.pack(side=tk.LEFT, padx=5)

        self.disconnect_button = tk.Button(button_frame, text="Desconectar", command=disconnect_from_server_threaded, bg=self.COLORS['button_danger'], fg="white", relief=tk.FLAT, font=("Arial", 10, "bold"), width=12)
        self.disconnect_button.pack(side=tk.LEFT, padx=5)
        
        self.status_label = tk.Label(button_frame, text="Estado: DESCONECTADO", font=("Arial", 10, "bold"), bg=self.COLORS['bg_frame'], fg=self.COLORS['status_disconnected'])
        self.status_label.pack(side=tk.RIGHT, padx=10)

        control_frame.grid_columnconfigure(1, weight=1)

        # --- Equipos de Prueba ---
        teams_frame = tk.LabelFrame(self.root, text="Equipos de Prueba", bg=self.COLORS['bg_frame'], fg=self.COLORS['text'], padx=10, pady=10, font=("Arial", 10))
        teams_frame.pack(padx=10, pady=5, fill=tk.X)
        
        for i, team_name in enumerate(TEAMS.keys()):
            btn = tk.Button(teams_frame, text=team_name, command=lambda name=team_name: self.load_team(name), bg=self.COLORS['bg_entry'], fg=self.COLORS['text_light'], relief=tk.FLAT, width=13)
            btn.grid(row=i // 6, column=i % 6, padx=5, pady=2)

        # --- Log de Mensajes ---
        log_frame = tk.LabelFrame(self.root, text="Log de Mensajes", bg=self.COLORS['bg_frame'], fg=self.COLORS['text'], padx=10, pady=10, font=("Arial", 10))
        log_frame.pack(padx=10, pady=5, fill=tk.BOTH, expand=True)

        self.log_area = scrolledtext.ScrolledText(log_frame, state='disabled', height=15, bg=self.COLORS['border'], fg=self.COLORS['text'], relief=tk.FLAT, wrap=tk.WORD)
        self.log_area.pack(fill=tk.BOTH, expand=True)

    def log_message(self, message, event_type="INFO", details=None, block_id=None):
        self.log_area.configure(state='normal')
        self.log_area.insert(tk.END, message + "\n")
        self.log_area.see(tk.END)
        self.log_area.configure(state='disabled')
        if client_id:
            worker_logger.log_event(worker_id=client_id, event_type=event_type, message=message, details=details, block_id=block_id)

    def update_status_labels(self):
        if connected:
            self.status_label.config(text=f"Estado: CONECTADO (ID: {client_id or 'N/A'})", fg=self.COLORS['status_connected'])
            self.connect_button.config(state=tk.DISABLED)
            self.disconnect_button.config(state=tk.NORMAL)
        else:
            self.status_label.config(text="Estado: DESCONECTADO", fg=self.COLORS['status_disconnected'])
            self.connect_button.config(state=tk.NORMAL)
            self.disconnect_button.config(state=tk.DISABLED)

    def calculate_hash_gui(self):
        correo = self.correo_entry.get().strip()
        cedula_i = self.cedula_i_entry.get().strip()
        cedula_ii = self.cedula_ii_entry.get().strip()
        is_valid, error_msg = validate_team_data(correo, cedula_i, cedula_ii)
        if not is_valid:
            messagebox.showerror("Error de Validación", error_msg)
            return
        hash_md5 = calculate_md5_hash(correo, cedula_i, cedula_ii)
        if hash_md5:
            self.hash_entry.config(state='normal')
            self.hash_entry.delete(0, tk.END)
            self.hash_entry.insert(0, hash_md5)
            self.hash_entry.config(state='readonly')
            self.log_message(f"Hash MD5 calculado: {hash_md5}")
        else:
            messagebox.showerror("Error", "No se pudo calcular el hash MD5")

    def load_team(self, team_name):
        data = TEAMS.get(team_name)
        if data:
            correo, cedula_i, cedula_ii, hash_val = data
            self.correo_entry.delete(0, tk.END)
            self.correo_entry.insert(0, correo)
            self.cedula_i_entry.delete(0, tk.END)
            self.cedula_i_entry.insert(0, cedula_i)
            self.cedula_ii_entry.delete(0, tk.END)
            self.cedula_ii_entry.insert(0, cedula_ii)
            
            self.hash_entry.config(state='normal')
            self.hash_entry.delete(0, tk.END)
            self.hash_entry.insert(0, hash_val)
            self.hash_entry.config(state='readonly')
            
            self.log_message(f"Equipo '{team_name}' cargado.")

# --- Funciones de Red y Lógica ---

def log_message(message, event_type="INFO", details=None, block_id=None):
    if app_gui:
        app_gui.log_message(message, event_type, details, block_id)

def update_status_labels():
    if app_gui:
        app_gui.update_status_labels()

def connect_to_server_threaded():
    thread = threading.Thread(target=connect_to_server, daemon=True)
    thread.start()

def send_json_message(sock, message_dict):
    try:
        message_str = json.dumps(message_dict) + '\n'
        sock.sendall(message_str.encode('utf-8'))
    except Exception as e:
        log_debug_ia(f"Error al enviar mensaje JSON: {e}", level='ERROR')
        raise

def connect_to_server():
    global client_socket, connected, client_id, sending_messages_thread
    if connected:
        log_message("Ya está conectado al servidor.")
        return

    server_host = app_gui.server_ip_entry.get().strip()
    if not server_host:
        log_message("Error: La dirección IP del servidor no puede estar vacía.")
        return

    try:
        log_message(f"Intentando conectar a {server_host}:{SERVER_PORT}...", "CONNECTION_ATTEMPT")
        client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        client_socket.connect((server_host, SERVER_PORT))
        connected = True
        log_message("Conectado exitosamente al servidor.", "CONNECTION_SUCCESS")
        
        correo = app_gui.correo_entry.get().strip()
        hash_md5 = app_gui.hash_entry.get().strip()

        if not correo or not hash_md5:
            log_message("Error: Correo y Hash MD5 son necesarios para conectar.")
            disconnect_from_server()
            return

        receive_thread = threading.Thread(target=receive_messages, daemon=True)
        receive_thread.start()
        
        login_message = {"type": "login", "payload": {"username": correo, "password": hash_md5}}
        send_json_message(client_socket, login_message)
        log_message(f"Enviando solicitud de login para: {correo}")
        
        # Actualizar GUI en el hilo principal
        root.after(100, update_status_labels)

    except ConnectionRefusedError:
        log_message(f"Conexión rechazada. Asegúrese de que el servidor esté en {server_host}:{SERVER_PORT}.")
        connected = False
        root.after(100, update_status_labels)
    except Exception as e:
        log_message(f"Error al conectar: {e}")
        connected = False
        root.after(100, update_status_labels)

def disconnect_from_server_threaded():
    thread = threading.Thread(target=disconnect_from_server, daemon=True)
    thread.start()

def disconnect_from_server():
    global connected, client_id, sending_messages_thread, is_processing_block
    if not connected:
        return
    
    sending_messages_thread = None

    try:
        if client_socket:
            logout_message = {"type": "logout", "payload": {"client_id": client_id or "unknown"}}
            send_json_message(client_socket, logout_message)
            log_message("Mensaje de logout enviado.")
            time.sleep(0.1)
    except Exception as e:
        log_message(f"Error enviando logout: {e}")
    finally:
        try:
            if client_socket:
                client_socket.shutdown(socket.SHUT_RDWR)
                client_socket.close()
        except Exception as e:
            log_message(f"Error cerrando socket: {e}")
        finally:
            connected = False
            client_id = None
            is_processing_block = False
            log_message("Desconectado del servidor.")
            if app_gui: # Asegurarse que la GUI exista
                root.after(100, update_status_labels)

def receive_messages():
    global client_id, connected, sending_messages_thread, is_processing_block
    buffer = ""
    while connected:
        try:
            data = client_socket.recv(BUFFER_SIZE)
            if not data:
                log_message("Servidor cerró la conexión.")
                disconnect_from_server()
                break
            buffer += data.decode('utf-8')
            while '\n' in buffer:
                msg_str, buffer = buffer.split('\n', 1)
                if not msg_str: continue
                
                def process_server_message(msg):
                    global is_processing_block, sending_messages_thread, client_id
                    try:
                        message = json.loads(msg)
                        msg_type = message.get("type")
                        payload = message.get("payload", {})
                        
                        if msg_type == "IMAGE_BLOCK":
                            if is_processing_block:
                                response = {"type": "BLOCK_REJECTED", "payload": {"block_id": payload.get('block_id'), "reason": "worker_busy"}}
                                send_json_message(client_socket, response)
                                log_message(f"Rechazado bloque {payload.get('block_id')} - Worker ocupado")
                                return
                            
                            is_processing_block = True
                            log_message(f"Recibido bloque de imagen {payload.get('block_id')} para procesar.")
                            threading.Thread(target=process_image_block_task, args=(payload,), daemon=True).start()

                        elif msg_type == "login_success":
                            client_id = payload.get("client_id")
                            log_message(f"Login exitoso! ID de Worker: {client_id}")
                            log_message(f"Mensaje del servidor: {payload.get('message')}")
                            if not sending_messages_thread:
                                sending_messages_thread = threading.Thread(target=send_status_updates, daemon=True)
                                sending_messages_thread.start()
                        
                        elif msg_type == "login_failure":
                            log_message(f"Login fallido: {payload.get('message')}")
                            disconnect_from_server()
                        
                        elif msg_type == "server_shutdown":
                            log_message(f"Servidor apagándose: {payload.get('message')}. Desconectando.")
                            disconnect_from_server()

                        else:
                            summary = {k: v for k, v in payload.items() if not isinstance(v, (list, dict))}
                            log_message(f"Mensaje del servidor ({msg_type}): {summary.get('message', str(summary))}")

                    except json.JSONDecodeError:
                        log_message(f"Error de JSON recibido (paquete potencialmente incompleto).")
                
                threading.Thread(target=process_server_message, args=(msg_str,), daemon=True).start()
        
        except ConnectionResetError:
            log_message("El servidor reinició la conexión.")
            disconnect_from_server()
            break
        except Exception as e:
            if connected:
                log_message(f"Error al recibir mensaje: {e}")
            break

def process_image_block_task(payload):
    global is_processing_block
    start_time = time.time()
    try:
        block_id = payload.get('block_id')
        block_hash = payload.get('hash')
        log_message(f"Procesando bloque {block_id}...", "PROCESSING_START", block_id=block_id)

        try:
            # ---> INICIO: Bloque de decodificación optimizado <---
            image_data_b64 = payload.get('image_data_b64')
            shape = payload.get('shape')
            dtype = payload.get('dtype')
            
            # 1. Decodificar la cadena Base64 a bytes.
            image_bytes = base64.b64decode(image_data_b64)
            
            # 2. Crear un array NumPy desde el buffer de bytes (extremadamente rápido).
            #    Esto reemplaza el lento `np.array(lista_de_listas)`.
            image_array = np.frombuffer(image_bytes, dtype=np.dtype(dtype)).reshape(shape)
            data_size = image_array.nbytes
            # ---> FIN: Bloque de decodificación optimizado <---

            hash_start_time = time.time()
            # Se calcula el hash sobre el array reconstruido.
            # NOTA: El servidor debe enviar el hash del bloque *antes* de la codificación Base64.
            calculated_hash = calculate_block_hash(image_array)
            hash_time = time.time() - hash_start_time
            
            if calculated_hash != block_hash:
                raise ValueError(f"Hash no coincide. Esperado: {block_hash}, Calculado: {calculated_hash}")
                
            log_message(f"Hash del bloque {block_id} verificado.", "HASH_VERIFIED", block_id=block_id)
            
            # El procesamiento del bloque ahora recibe un array de NumPy directamente.
            processed_array, processed_hash = process_image_block(image_array)
            
            if processed_array is None or processed_hash is None:
                raise RuntimeError("El procesamiento del bloque falló.")

            network_start_time = time.time()

            # ---> INICIO: Bloque de codificación para envío optimizado <---
            # 1. Convertir el array de NumPy procesado a bytes.
            processed_bytes = processed_array.tobytes()
            # 2. Codificar los bytes a Base64 y luego a una cadena utf-8 para el JSON.
            processed_b64 = base64.b64encode(processed_bytes).decode('utf-8')
            
            # 3. Crear el payload con la cadena Base64, forma y tipo de dato.
            #    Esto reemplaza el lento `processed_array.tolist()`.
            result = {
                "type": "IMAGE_BLOCK_COMPLETED",
                "payload": {
                    "block_id": block_id,
                    "processed_data_b64": processed_b64,
                    "shape": processed_array.shape,
                    "dtype": str(processed_array.dtype),
                    "hash": processed_hash
                }
            }
            # ---> FIN: Bloque de codificación para envío optimizado <---

            send_json_message(client_socket, result)
            network_time = time.time() - network_start_time
            
            end_time = time.time()
            worker_logger.log_processing_metrics(client_id, block_id, start_time, end_time, data_size, hash_time, network_time)
            log_message(f"Bloque {block_id} procesado y enviado. Tiempo total: {(end_time - start_time):.3f}s", "BLOCK_COMPLETED", block_id=block_id)

        except Exception as e:
            log_message(f"Error procesando bloque {block_id}: {str(e)}", "PROCESSING_ERROR", block_id=block_id)
            error_msg = {"type": "IMAGE_BLOCK_ERROR", "payload": {"block_id": block_id, "error": "processing_error", "details": str(e)}}
            send_json_message(client_socket, error_msg)
    
    finally:
        is_processing_block = False

def send_status_updates():
    while connected and sending_messages_thread:
        if client_id:
            try:
                status_message = {"type": "status_update", "payload": {"client_id": client_id, "timestamp": time.time(), "info": "Ready for task."}}
                if client_socket:
                    send_json_message(client_socket, status_message)
            except Exception as e:
                log_message(f"Error enviando estado: {e}")
                disconnect_from_server()
                break
        time.sleep(15) # Enviar cada 15 segundos para no saturar

def on_closing():
    if messagebox.askokcancel("Salir", "¿Desea desconectarse y salir?"):
        disconnect_from_server()
        root.destroy()

# --- Ejecución Principal ---
if __name__ == "__main__":
    init_debug_db()
    root = tk.Tk()
    app_gui = WorkerNodeGUI(root)
    root.mainloop()
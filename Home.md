# Manual Técnico: Sistema de Calculadora Distribuida con Ice y Kafka

## 1. Introducción
El sistema de calculadora distribuida es una solución robusta que combina el middleware **Ice (Internet Communications Engine)** con la plataforma de streaming **Apache Kafka** para proporcionar operaciones matemáticas básicas en una arquitectura desacoplada y escalable.

### Características principales:
- Operaciones matemáticas básicas (suma, resta, multiplicación, división)
- Comunicación asíncrona mediante Kafka
- Gestión de errores (incluyendo división por cero)
- Arquitectura modular y extensible
- Fácil despliegue y configuración

## 2. Arquitectura del Sistema

### Diagrama de Componentes
```
+---------------+       +-------------+       +---------+       +----------+
|  Productor    | ----> | Kafka       | ----> | Gateway | ----> | Servidor |
| (Cliente)     |       | (Message    |       | (Bridge |       | Ice      |
|               | <---- | Broker)     | <---- | Kafka-Ice)|      | (Cálculos)|
+---------------+       +-------------+       +---------+       +----------+
```

### Flujo de Comunicación
1. Cliente envía solicitud JSON a tópico `calculator_requests`
2. Gateway consume mensajes y ejecuta operación en servidor Ice
3. Servidor procesa la operación matemática
4. Gateway envía resultado a tópico `calculator_responses`
5. Cliente recibe respuesta en formato JSON

## 3. Requisitos del Sistema

### 3.1. Dependencias de Software
- Python 3.7+
- Apache Kafka 2.8+
- ZeroC Ice 3.7+
- Librerías Python:
  - `confluent-kafka`
  - `zeroc-ice`

### 3.2. Configuración de Kafka
```bash
# Crear tópicos necesarios
.\bin\windows\kafka-topics.bat --create --topic calculator_requests --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
.\bin\windows\kafka-topics.bat --create --topic calculator_responses --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

## 4. Componentes del Sistema

### 4.1. Servidor Ice (`server.py`)
**Responsabilidad:** Implementa la lógica de cálculo matemático.

```python
class CalculatorI(Demo.Calculator):
    def sum(self, op1, op2, current=None):
        return op1 + op2
    
    def div(self, op1, op2, current=None):
        if op2 == 0.0:
            raise Demo.DivisionByZero(reason="Division by zero")
        return op1 / op2
```

**Iniciar servidor:**
```bash
python server.py
```

### 4.2. Kafka Gateway (`gateway.py`)
**Responsabilidad:** Actúa como puente entre Kafka y el servidor Ice.

```python
class KafkaCalculatorGateway:
    def process_request(self, msg):
        try:
            data = json.loads(msg.value().decode('utf-8'))
            # ... validación y procesamiento ...
            
            if operation == "sum":
                result = self.calculator.sum(op1, op2)
            # ... otras operaciones ...
            
            response = {"id": req_id, "status": True, "result": result}
        except Exception as e:
            response = {"id": req_id, "status": False, "error": str(e)}
```

**Iniciar gateway:**
```bash
python gateway.py
```

### 4.3. Cliente (Productor/Consumidor)
**Formato de solicitud:**
```json
{
  "id": "operación-123",
  "operation": "sum",
  "args": {
    "op1": 5.0,
    "op2": 10.4
  }
}
```

**Formato de respuesta exitosa:**
```json
{
  "id": "operación-123",
  "status": true,
  "result": 15.4
}
```

**Formato de respuesta con error:**
```json
{
  "id": "operación-456",
  "status": false,
  "error": "Demo.DivisionByZero: reason: 'Division by zero'"
}
```

## 5. Operaciones Soportadas

| Operación    | Nombre en JSON | Parámetros requeridos |
|--------------|----------------|------------------------|
| Suma         | `sum`          | `op1`, `op2`          |
| Resta        | `sub`          | `op1`, `op2`          |
| Multiplicación| `mult`         | `op1`, `op2`          |
| División     | `div`          | `op1`, `op2`          |

## 6. Configuración Avanzada

### 6.1. Endpoint del Servidor Ice
Modificar en `gateway.py`:
```python
ice_proxy="calculator:default -p 10000"
```

### 6.2. Configuración de Kafka
Ajustar en `gateway.py`:
```python
config = {
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'calculator-group',
    'auto.offset.reset': 'earliest'
}
```

### 6.3. Configuración de Puertos
Cambiar puerto Ice en `server.py`:
```python
adapter = self.communicator().createObjectAdapterWithEndpoints(
    "CalculatorAdapter", "default -p 10000")
```

## 7. Ejemplos de Uso

### 7.1. Envío de Solicitudes
```bash
# Suma
echo {"id":"op1","operation":"sum","args":{"op1":5.0,"op2":10.4}} | .\bin\windows\kafka-console-producer.bat --topic calculator_requests --bootstrap-server localhost:9092

# División (generará error)
echo {"id":"op2","operation":"div","args":{"op1":10.0,"op2":0.0}} | .\bin\windows\kafka-console-producer.bat --topic calculator_requests --bootstrap-server localhost:9092
```

### 7.2. Monitoreo de Respuestas
```bash
.\bin\windows\kafka-console-consumer.bat --topic calculator_responses --bootstrap-server localhost:9092 --from-beginning
```

### Salida esperada:
```json
{"id":"op1","status":true,"result":15.4}
{"id":"op2","status":false,"error":"Demo.DivisionByZero: reason: 'Division by zero'"}
```

## 8. Manejo de Errores

### Códigos de Error Comunes
| Error                       | Causa probable                          | Solución                     |
|-----------------------------|-----------------------------------------|------------------------------|
| `DivisionByZero`            | Intento de división por cero            | Validar operandos antes de enviar |
| `OperationNotSupported`     | Operación no implementada               | Verificar nombre de operación |
| `MissingOperands`           | Faltan operandos en la solicitud        | Revisar estructura JSON      |
| `ConnectionRefused`         | Servidor Ice no disponible              | Verificar si server.py está ejecutándose |
| `KafkaTimeoutError`         | Kafka no responde                       | Verificar estado del broker de Kafka |

## 9. Pruebas y Validación

### Suite de Pruebas Automatizadas
```bash
# Prueba de operaciones válidas
python -m unittest test_operations.py

# Prueba de manejo de errores
python -m unittest test_error_handling.py
```

### Pruebas Manuales
```bash
# Prueba de carga (ejecutar en terminal separada)
python stress_test.py --requests 1000 --threads 4
```

## 10. Mejoras Futuras

1. **Soporte para operaciones avanzadas**:
   - Potenciación
   - Raíces
   - Funciones trigonométricas

2. **Autenticación y Seguridad**:
   - SSL/TLS para comunicación con Kafka
   - Autenticación mediante tokens JWT

3. **Monitoreo y Logging**:
   - Integración con Prometheus/Grafana
   - Logs estructurados en formato JSON

4. **Escalabilidad Horizontal**:
   - Balanceo de carga entre múltiples instancias del gateway
   - Particionamiento de tópicos en Kafka

## 11. Solución de Problemas

### Problema: No se reciben respuestas
**Pasos de diagnóstico:**
1. Verificar que el servidor Ice esté en ejecución
2. Comprobar que el gateway está procesando mensajes
3. Confirmar que los tópicos existen en Kafka:
   ```bash
   .\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092
   ```
4. Inspeccionar mensajes en los tópicos:
   ```bash
   .\bin\windows\kafka-console-consumer.bat --topic calculator_requests --bootstrap-server localhost:9092 --from-beginning
   ```

### Problema: Operaciones lentas
**Posibles soluciones:**
- Aumentar número de particiones en Kafka:
  ```bash
  .\bin\windows\kafka-topics.bat --alter --topic calculator_requests --partitions 3 --bootstrap-server localhost:9092
  ```
- Ejecutar múltiples instancias del gateway
- Optimizar configuración de Ice (pool de threads)

## 12. Conclusión
Este sistema demuestra una arquitectura moderna que combina las fortalezas de Ice para RPCs eficientes con la escalabilidad y resiliencia de Kafka. El diseño desacoplado permite:
- Actualizaciones independientes de componentes
- Escalabilidad horizontal
- Tolerancia a fallos
- Fácil integración con nuevos clientes

El sistema está listo para implementarse en entornos de producción con las configuraciones de seguridad y monitoreo adecuadas.
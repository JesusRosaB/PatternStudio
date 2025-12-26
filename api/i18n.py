TEXTS = {
    "es": {
        "meta": {
            "title": "PatternStudio API",
            "description": """
            # 🎯 PatternStudio API
            
            **Plataforma de Complex Event Processing con Despliegue Dinámico**
            
            API REST para gestionar patrones de detección de eventos complejos en Apache Flink.
            
            ## ✨ Características
            * **Hot Deploy**: Actualiza reglas sin reiniciar Flink.
            * **AI Powered**: Generación de reglas con Gemini AI.
            * **Tipos de Ventanas**: Simple, Tumbling, Sliding, Session, Join, Sequence.
            """,
            "tags": [
                {"name": "Patrones", "description": "CRUD de reglas de detección"},
                {"name": "IA", "description": "Generación asistida con Inteligencia Artificial"},
                {"name": "Sistema", "description": "Health checks y configuración"},
                {"name": "Streaming", "description": "WebSockets y alertas en tiempo real"}
            ]
        },
        "endpoints": {
            "health": "Verificar estado del sistema",
            "list": "Listar todos los patrones",
            "get": "Obtener detalle de un patrón",
            "create": {
                "sum": "Crear o actualizar patrón",
                "desc": "Valida la lógica, guarda en DB y envía el evento a Kafka 'rules-control'."
            },
            "toggle": "Activar/Desactivar patrón",
            "delete": "Eliminar patrón",
            "ai": {
                "sum": "Generar patrón con IA",
                "desc": "Convierte lenguaje natural (ej: 'temperatura > 50 por 10 seg') a JSON válido."
            },
            "templates": "Obtener plantillas predefinidas",
            "ws": "Stream de alertas en tiempo real (WebSocket)"
        }
    },
    "en": {
        "meta": {
            "title": "PatternStudio API (EN)",
            "description": """
            # 🎯 PatternStudio API
            
            **Complex Event Processing Platform with Dynamic Deployment**
            
            REST API to manage complex event detection patterns in Apache Flink.
            
            ## ✨ Features
            * **Hot Deploy**: Update rules without restarting Flink.
            * **AI Powered**: Rule generation with Gemini AI.
            * **Window Types**: Simple, Tumbling, Sliding, Session, Join, Sequence.
            """,
            "tags": [
                {"name": "Patterns", "description": "Detection rules CRUD"},
                {"name": "AI", "description": "AI-assisted generation"},
                {"name": "System", "description": "Health checks and configuration"},
                {"name": "Streaming", "description": "WebSockets and real-time alerts"}
            ]
        },
        "endpoints": {
            "health": "Check system status",
            "list": "List all patterns",
            "get": "Get pattern details",
            "create": {
                "sum": "Create or update pattern",
                "desc": "Validates logic, saves to DB, and sends event to 'rules-control' Kafka topic."
            },
            "toggle": "Enable/Disable pattern",
            "delete": "Delete pattern",
            "ai": {
                "sum": "Generate pattern with AI",
                "desc": "Converts natural language (e.g., 'temp > 50 for 10 sec') into valid JSON."
            },
            "templates": "Get predefined templates",
            "ws": "Real-time alerts stream (WebSocket)"
        }
    }
}
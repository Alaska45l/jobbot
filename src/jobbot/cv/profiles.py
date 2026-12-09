"""Datos de los CV de JobBot, independientes de la presentación en Typst."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import date

from jobbot.cv.courses import COURSES, SuggestedCourse


CONTACT = {
    "nombre": "Alaska E. Gonzalez",
    "ubicacion": "Mar del Plata, Buenos Aires",
    "email": "alaska45lgon@gmail.com",
    "telefono": "(2262) 63-3652",
    "portfolio": "alaska45l.github.io",
    "github": "github.com/alaska45l",
}


@dataclass(frozen=True, slots=True)
class Entry:
    """Puesto, estudio o proyecto con los datos que se muestran juntos."""

    name: str
    period: str = ""
    detail: str = ""
    points: tuple[str, ...] = ()
    url: str = ""


@dataclass(frozen=True, slots=True)
class Employment:
    organization: str
    period: str
    city: str

    def for_role(self, role: str, *points: str) -> Entry:
        return Entry(self.organization, self.period, f"{role} · {self.city}", points)


# El repositorio menciona el carnet, pero no registra fecha de vencimiento.
# Cargar la fecha del documento para que el generador lo incluya automáticamente.
CARNET_MANIPULACION_VENCE: date | None = None
CARNET_MANIPULACION = "Carnet de Manipulación de Alimentos (PBA)"

# Registrar una referencia verificable antes de incluir el reporte en una
# postulación que mencione seguridad o control de accesos.
REPORTE_RESPONSABLE_REFERENCIA: str | None = None
REPORTE_RESPONSABLE = "Reporte responsable de un problema de control de accesos."

DEFAULT_SECTIONS = ("experience", "education", "projects", "skills", "idiomas")


@dataclass(frozen=True, slots=True)
class CVProfile:
    code: str
    title: str
    summary: str
    accent: str
    experience: tuple[Entry, ...]
    education: tuple[Entry, ...]
    skills: tuple[str, ...] = ()
    idiomas: str = ""
    projects: tuple[Entry, ...] = ()
    suggested_courses: tuple[SuggestedCourse, ...] = ()
    sections: tuple[str, ...] = DEFAULT_SECTIONS
    show_portfolio: bool = False
    show_github: bool = False
    show_photo: bool = True
    food_handling: bool = False
    emphasis: tuple[str, ...] = ()


SECUNDARIO = Entry(
    "Educación secundaria completa", "2015–2021", "Escuela Secundaria Media N.º 2 Florentino Ameghino",
)
FISICA = Entry(
    "Licenciatura en Física", "Desde 2025",
    "Universidad Nacional de Mar del Plata · En curso",
)
INFORMATICA = Entry(
    "Tecnicatura Universitaria en Desarrollo de Aplicaciones Informáticas",
    "2022–2024", "UNICEN · Período de cursada",
)
MEDICINA = Entry(
    "Medicina, ciclo básico", "2024–2025",
    "Universidad Nacional de Mar del Plata · Estudios parciales de la carrera",
)

CAFETERIAS = Employment("Ozora Café · Gavia · Croissant Café", "Desde 2026", "Mar del Plata")
FALUCHO = Employment("Falucho Café", "10/2025–02/2026", "Mar del Plata")
OPERACIONES = Employment(
    "Falucho · La MilaPizza · Tres Picos", "12/2023–01/2026", "Necochea y Mar del Plata",
)
SOPORTE = Employment("Soporte técnico independiente", "2023–2025", "Necochea")
PROYECTOS_PROPIOS = Employment("Proyectos independientes", "Desde 2024", "Mar del Plata")
TOLEDO = Employment("Supermercados Toledo", "07/2025–02/2026", "Mar del Plata")
FALUCHO_CAJA = Employment("Falucho Café", "10/2024–02/2025", "Mar del Plata")
TANITAS = Employment("Autoservicio Las Tanitas", "12/2017–08/2019", "Necochea")

MOSTRADOR_COMERCIAL = replace(FALUCHO, organization="Comercio gastronómico local")
ATENCION_INDEPENDIENTE = replace(SOPORTE, organization="Actividad independiente")
GESTION_COMERCIAL = replace(OPERACIONES, organization="Comercios gastronómicos locales")

COBROS = "Cobro en efectivo, con tarjetas y QR mediante terminales POS."
ATENCION_SOPORTE = SOPORTE.for_role(
    "Atención a clientes", "Atención de consultas y explicación de soluciones a usuarios.",
)
INGLES_ATENCION = "Inglés avanzado para atención al público y consultas de turistas."
INGLES_TECNICO = "Inglés para lectura de documentación técnica."
EXPERIENCIA_RECEPCION = (
    MOSTRADOR_COMERCIAL.for_role(
        "Atención al cliente y caja",
        "Atención presencial en mostrador y organización de pedidos en horarios de alta concurrencia.",
        "Respuesta a consultas sobre productos y coordinación de pedidos con el equipo.",
        "Cobros, emisión de comprobantes y rendición de caja al cierre del turno.",
    ),
    ATENCION_INDEPENDIENTE.for_role(
        "Atención a usuarios",
        "Recepción de consultas de usuarios y registro de los problemas informados.",
        "Explicación de soluciones y orientación para el uso de las herramientas de trabajo.",
        "Instalación y configuración de programas de oficina, impresoras y otros periféricos.",
    ),
)


PROFILES = {
    profile.code: profile
    for profile in (
        CVProfile(
            code="CV_Camarera",
            title="Camarera de salón",
            accent="#2F4858",
            emphasis=(
                "servicio de mesa", "toma de comandas", "bandeja", "coordinación con cocina y barra",
                "seguimiento de mesas", "fajinado de vajilla", "terminales POS",
            ),
            summary=(
                "Experiencia en servicio de mesa y atención al cliente en cafeterías de Mar del Plata. "
                "Me desenvuelvo en turnos de alta demanda, desde la recepción y toma de comandas "
                "hasta el servicio con bandeja y el cobro. Coordino con cocina y barra para dar "
                "seguimiento a los pedidos y mantener el salón listo para el siguiente servicio."
            ),
            experience=(
                CAFETERIAS.for_role(
                    "Camarera de salón · Cobertura de turnos",
                    "Recepción y ubicación de comensales, presentación de la carta y respuesta a consultas.",
                    "Toma de comandas y coordinación con cocina y barra para organizar la salida de los pedidos.",
                    "Servicio de cafetería, pastelería y platos con bandeja. Seguimiento de mesas durante el turno.",
                    "Preparación y acondicionamiento de mesas, con fajinado de vajilla, cubiertos y cristalería.",
                ),
                FALUCHO.for_role(
                    "Atención en salón y mostrador",
                    "Atención en salón y mostrador durante la temporada y en horarios de mayor concurrencia.",
                    "Entrega de pedidos de cafetería y pastelería, reposición de vitrinas y orden del salón.",
                    "Manejo de terminales POS, emisión de comprobantes y rendición de caja al cierre.",
                ),
                ATENCION_SOPORTE,
            ),
            education=(SECUNDARIO,),
            skills=(
                "Uso de comanderos y sistemas POS. Cobro en mesa o mostrador con efectivo, tarjetas y QR.",
                "Buenas prácticas de higiene y limpieza de mesas y estaciones de servicio.",
            ),
            idiomas="Inglés avanzado para explicar la carta, tomar pedidos y orientar a turistas.",
            suggested_courses=(COURSES["salon"],),
            food_handling=True,
        ),
        CVProfile(
            code="CV_Barista",
            title="Barista",
            accent="#5C3A21",
            emphasis=(
                "barra de cafetería", "máquina espresso", "calibración del molino",
                "texturización de leche", "despacho de pedidos de barra", "lanza de vapor",
                "cierre de caja",
            ),
            summary=(
                "Experiencia en barra de cafetería, desde la puesta a punto del molino y la máquina "
                "espresso hasta la preparación y el despacho de bebidas. Atiendo consultas de la carta, "
                "organizo los pedidos de barra y trabajo en equipo para sostener el servicio en horas pico. "
                "También tengo experiencia en mostrador, caja y reposición de insumos."
            ),
            experience=(
                CAFETERIAS.for_role(
                    "Barista · Cobertura de turnos",
                    "Calibración del molino y preparación de espresso. Texturización de leche para bebidas de la carta.",
                    "Preparación de bebidas calientes y frías, presentación y despacho de pedidos de barra.",
                    "Atención en mostrador, recomendación de bebidas y coordinación de pedidos de café y pastelería.",
                    "Purga de la lanza de vapor, limpieza de la máquina y orden de la barra al cierre.",
                ),
                FALUCHO.for_role(
                    "Mostrador de cafetería y caja",
                    "Despacho de café, infusiones y pastelería en mostrador, con atención en temporada turística.",
                    "Reposición de vitrinas y control de insumos de barra, con rotación por orden de ingreso (PEPS).",
                    "Cobro en efectivo, tarjetas y QR mediante POS, emisión de comprobantes y cierre de caja.",
                ),
                SOPORTE.for_role(
                    "Atención a clientes", "Asistencia a usuarios y configuración de equipos e impresoras.",
                ),
            ),
            education=(SECUNDARIO,),
            skills=(
                "Organización de la estación de barra y control de insumos durante el servicio.",
                "Higiene del puesto y buenas prácticas de manipulación de alimentos.",
            ),
            idiomas="Inglés avanzado para atender en mostrador, explicar la carta y tomar pedidos.",
            suggested_courses=(COURSES["barista"],),
            food_handling=True,
        ),
        CVProfile(
            code="CV_Caja_Reposicion",
            title="Cajera y repositora",
            accent="#7B2D26",
            emphasis=(
                "línea de cajas", "control de stock", "pagos QR", "arqueos",
                "control de vencimientos", "recepción de mercadería", "PEPS", "control de remitos",
            ),
            summary=(
                "Experiencia en línea de cajas y reposición en supermercados y comercios. "
                "Puedo cubrir la apertura, los cobros y el cierre de turno, además de apoyar la "
                "recepción de mercadería y el acondicionamiento de góndolas. Trabajo con control de "
                "stock y rotación de productos por orden de ingreso (PEPS)."
            ),
            experience=(
                TOLEDO.for_role(
                    "Caja y reposición de salón",
                    "Cobro en efectivo, con tarjetas, pagos QR y tickets alimentarios mediante el sistema de caja.",
                    "Apertura, control de fondo, arqueos y conciliación de comprobantes del POS al cierre.",
                    "Reposición y orden de góndolas, revisión de precios y cartelería de promociones.",
                    "Control de vencimientos y retiro de productos dañados. Orientación a clientes en el salón.",
                ),
                FALUCHO_CAJA.for_role(
                    "Mostrador y caja",
                    "Atención al público, despacho de pedidos y cobro con POS en mostrador.",
                    "Emisión de comprobantes, rendición de caja y control de stock de insumos y vitrinas.",
                ),
                TANITAS.for_role(
                    "Reposición y atención en caja",
                    "Recepción de mercadería de proveedores locales, control de pedidos y almacenamiento.",
                    "Reposición de estanterías, actualización de precios y pesaje y etiquetado de frutas y verduras.",
                    "Apoyo en caja en temporada y mantenimiento del orden del local y la trastienda.",
                ),
            ),
            education=(SECUNDARIO,),
            skills=(
                "Terminales LaPos, Clover y Posnet. Cobros con Mercado Pago y Cuenta DNI.",
                "Conteos de inventario y control de remitos al recibir mercadería.",
                "Orden de depósito y conservación de la cadena de frío en lácteos y congelados.",
            ),
            idiomas=INGLES_ATENCION,
            suggested_courses=(COURSES["caja"],),
            food_handling=True,
        ),
        CVProfile(
            code="CV_Atencion_Cliente",
            title="Atención al cliente y caja",
            accent="#9B2226",
            emphasis=(
                "atención al cliente", "atención en mostrador", "seguimiento de pedidos",
                "terminales POS", "rendición de caja", "reposición de mercadería",
            ),
            summary=(
                "Experiencia en atención al cliente, mostrador y caja. Oriento sobre los productos, "
                "recibo pedidos y acompaño el proceso hasta la entrega o el cobro. En horas de mayor "
                "movimiento, coordino con el equipo la atención y la reposición para mantener el local "
                "ordenado y facilitar el servicio."
            ),
            experience=(
                CAFETERIAS.for_role(
                    "Atención al público · Cobertura de turnos",
                    "Atención en mostrador, asesoramiento sobre la oferta del local y respuesta a consultas.",
                    "Toma y seguimiento de pedidos, coordinación con el equipo y entrega a clientes.",
                    "Apoyo en la atención durante horas pico y organización del sector de atención.",
                ),
                MOSTRADOR_COMERCIAL.for_role(
                    "Mostrador y caja",
                    COBROS,
                    "Emisión de comprobantes, control de cobros y rendición de caja al cierre del turno.",
                    "Control de insumos, reposición de mercadería y organización de la exhibición en vitrinas.",
                ),
                ATENCION_INDEPENDIENTE.for_role(
                    "Atención a clientes",
                    "Recepción de consultas y registro de los problemas informados.",
                    "Explicación de soluciones en lenguaje claro y orientación para el uso de herramientas.",
                ),
            ),
            education=(SECUNDARIO,),
            skills=(
                "Manejo de terminales POS y cobros con Mercado Pago y Cuenta DNI.",
                "Herramientas básicas de oficina para registrar pedidos y consultas.",
                "Orden de exhibición y prácticas de higiene en sectores de atención presencial.",
            ),
            idiomas=INGLES_ATENCION,
            suggested_courses=(COURSES["ventas"], COURSES["caja"]),
        ),
        CVProfile(
            code="CV_FrontOffice",
            title="Recepción y asistencia administrativa",
            accent="#1B3B6F",
            emphasis=(
                "recepción de visitantes", "atención telefónica",
                "derivación al área correspondiente", "organización de agendas", "Google Drive",
                "Excel", "WhatsApp Business",
            ),
            summary=(
                "Orientada a la recepción de visitantes, la atención telefónica y la asistencia "
                "administrativa. Mi experiencia en atención al público y soporte a usuarios me permite "
                "escuchar consultas, registrar lo necesario y explicar los pasos a seguir. Manejo "
                "herramientas de oficina para organizar agendas, documentación y comunicaciones."
            ),
            experience=EXPERIENCIA_RECEPCION,
            education=(SECUNDARIO,),
            skills=(
                "Recepción presencial y telefónica, registro de consultas y derivación al área correspondiente.",
                "Organización de agendas en Calendar, seguimiento de comunicaciones y archivo en Google Drive.",
                "Excel y Sheets para planillas de registro. Word para documentos y combinación de correspondencia.",
                "Correo electrónico y WhatsApp Business para comunicaciones de recepción.",
            ),
            idiomas=INGLES_ATENCION,
            suggested_courses=(COURSES["administracion"], COURSES["excel"]),
        ),
        CVProfile(
            code="CV_Recepcion_Sanitaria",
            title="Recepción sanitaria y secretariado médico",
            accent="#24576A",
            emphasis=(
                "ciclo básico de Medicina", "organización de turnos", "orientación al paciente",
                "reprogramación de turnos", "datos de admisión", "agendas digitales",
            ),
            summary=(
                "Orientada a puestos iniciales de recepción en consultorios y centros de salud. "
                "Combino la formación universitaria del ciclo básico de Medicina con experiencia "
                "en atención al público. Me interesa aplicar esa base a la organización de turnos, "
                "la orientación al paciente y el manejo discreto de la documentación."
            ),
            experience=EXPERIENCIA_RECEPCION,
            education=(MEDICINA, SECUNDARIO),
            projects=(
                Entry(
                    "Recepción en consultorio", detail="Ejercicio simulado",
                    points=(
                        "Ejercicio de asignación, confirmación y reprogramación de turnos con una agenda de ejemplo.",
                        "Registro de consultas y orientación sobre requisitos previos a la atención.",
                        "Organización de documentación y revisión de los datos de admisión con información ficticia.",
                    ),
                ),
            ),
            skills=("Planillas de cálculo, agendas digitales y comunicación telefónica.",),
            idiomas="Inglés avanzado para consultas y lectura de correspondencia.",
            suggested_courses=(COURSES["medico"],),
        ),
        CVProfile(
            code="CV_Recepcion_Hotelera",
            title="Recepción hotelera",
            accent="#354B70",
            emphasis=(
                "recepción hotelera", "atención de huéspedes", "temporada de verano",
                "seguimiento de solicitudes", "agenda digital", "inglés avanzado",
            ),
            summary=(
                "Orientada a recepción hotelera en Mar del Plata. Tengo experiencia en atención al público "
                "durante la temporada, resolución de consultas de mostrador y manejo de cobros. Busco "
                "aplicar esa experiencia a la atención de huéspedes, el seguimiento de solicitudes y la "
                "coordinación con el equipo del alojamiento."
            ),
            experience=(
                CAFETERIAS.for_role(
                    "Atención al público · Cobertura de turnos",
                    "Recepción de clientes, orientación sobre la carta y respuesta a consultas en mostrador.",
                    "Seguimiento de pedidos y coordinación con barra y salón durante los picos de atención.",
                ),
                MOSTRADOR_COMERCIAL.for_role(
                    "Atención al público en zona turística",
                    "Atención a clientes locales y visitantes durante la temporada de verano.",
                    "Cobro con POS en mostrador, emisión de comprobantes y rendición al cierre del turno.",
                    "Reposición de vitrinas y mantenimiento del orden en el sector de atención.",
                ),
                ATENCION_INDEPENDIENTE.for_role(
                    "Atención a usuarios",
                    "Recepción de solicitudes, registro de incidencias y explicación de soluciones.",
                    "Asistencia con herramientas de oficina y configuración de equipos.",
                ),
            ),
            education=(SECUNDARIO,),
            skills=(
                "Comunicación presencial, telefónica y por correo electrónico para orientar a visitantes.",
                "Agenda digital y planillas para registrar datos y dar seguimiento a solicitudes.",
            ),
            idiomas="Inglés avanzado para atención a turistas, orientación presencial y comunicación telefónica.",
            suggested_courses=(COURSES["hotel"],),
        ),
        CVProfile(
            code="CV_BackOffice",
            title="Back Office y operaciones digitales",
            accent="#2D5F5D",
            emphasis=(
                "sistemas de gestión", "Morphi", "control de inventario", "pedidos a proveedores",
                "facturación electrónica", "tablas dinámicas", "Google Workspace", "SQL",
            ),
            summary=(
                "Experiencia en operaciones comerciales y sistemas de gestión. Trabajo con pedidos, "
                "inventario y facturación, desde la carga de información en el sistema hasta la "
                "revisión de reportes. Combino esa experiencia con formación informática para detectar "
                "inconsistencias, ordenar registros y documentar procedimientos del equipo."
            ),
            experience=(
                GESTION_COMERCIAL.for_role(
                    "Operaciones comerciales y gestión de stock",
                    "Alta y actualización de productos, precios, descuentos y promociones en el sistema Morphi.",
                    "Seguimiento de pedidos de salón y delivery y resolución de inconsistencias en la carga.",
                    "Control de inventario, rotación de insumos, registro de mermas y alertas de stock bajo.",
                    "Coordinación de pedidos a proveedores según consumo y disponibilidad.",
                    "Facturación electrónica (ARCA, ex-AFIP), arqueos y exportación de reportes de ventas.",
                    "Capacitación al personal en carga de pedidos y uso de los sistemas de gestión.",
                ),
            ),
            education=(INFORMATICA,),
            projects=(
                Entry(
                    "Elixir Exclusive", detail="Proyecto propio de operaciones digitales",
                    points=("Gestión de productos y datos del catálogo desde un panel de administración.",),
                    url="https://github.com/Alaska45l/elixir",
                ),
                Entry(
                    "Invariant.ar", detail="Proyecto propio de gestión de información",
                    points=("Organización de registros, formularios y flujos de consulta y edición.",),
                    url="https://invariant.ar/",
                ),
            ),
            skills=(
                "Excel con fórmulas y tablas dinámicas para revisar información y organizar reportes.",
                "Google Workspace para planillas y documentación. Consultas SQL para revisar datos.",
            ),
            idiomas=INGLES_TECNICO,
            suggested_courses=(COURSES["administracion"], COURSES["excel"]),
            sections=("experience", "skills", "projects", "education", "idiomas"),
            show_portfolio=True,
        ),
        CVProfile(
            code="CV_Ciencia",
            title="Control de calidad industrial junior",
            accent="#2D5F5D",
            emphasis=(
                "análisis cuantitativo", "documentación técnica", "registro de mermas",
                "cálculos exactos de referencia", "metrología", "trazabilidad",
            ),
            summary=(
                "Estudiante de Física con formación en análisis cuantitativo y experiencia operativa "
                "en el control de insumos. Me interesa aplicar esa base al registro de datos, el "
                "seguimiento de procesos y la documentación técnica en industrias alimentarias, "
                "pesqueras y farmacéuticas."
            ),
            experience=(
                OPERACIONES.for_role(
                    "Seguimiento de insumos y registros",
                    "Control de inventario, rotación de insumos, registro de mermas y alertas de stock bajo.",
                    "Seguimiento de pedidos a proveedores según consumo, disponibilidad y necesidades del local.",
                    "Revisión de reportes diarios y detección de diferencias entre pedidos, registros y existencias.",
                    "Orientación al equipo sobre los procedimientos de carga y uso del sistema.",
                ),
            ),
            education=(FISICA, INFORMATICA),
            projects=(
                Entry(
                    "Alaska Math Lab", detail="Proyecto independiente de simulación matemática",
                    points=(
                        "Comparación de resultados de simulaciones interactivas con cálculos exactos de referencia.",
                        "Clasificación de errores de interpretación y registro de criterios para distinguir los tipos de error.",
                    ),
                    url="https://alaska45l.github.io/math/",
                ),
            ),
            skills=(
                "Formación académica en medición, fundamentos de metrología, modelado y análisis cuantitativo.",
                "Excel para revisar registros, organizar resultados y detectar inconsistencias.",
                "Conocimientos de trazabilidad, seguimiento de insumos y documentación de procedimientos.",
            ),
            idiomas=INGLES_TECNICO,
            suggested_courses=(COURSES["calidad"], COURSES["bpm"], COURSES["haccp"]),
            sections=("education", "experience", "projects", "skills", "idiomas"),
            food_handling=True,
        ),
        CVProfile(
            code="CV_IT_QA",
            title="QA Tester Junior",
            accent="#2D5F5D",
            emphasis=(
                "QA manual", "casos de prueba", "reproducción de errores", "APIs REST", "SQL",
                "agentes de IA", "validación manual", "registro de incidencias",
            ),
            summary=(
                "QA manual para aplicaciones web, con foco en pruebas funcionales y reproducción de errores. "
                "Registro los pasos y resultados de cada incidencia para que otra persona pueda repetir "
                "la prueba y verificar el comportamiento."
            ),
            experience=(
                PROYECTOS_PROPIOS.for_role(
                    "Desarrollo y pruebas funcionales",
                    "Diseño y ejecución de casos de prueba para formularios, acceso de usuarios y navegación.",
                    "Preparación de casos límite con agentes de IA y organización de escenarios en espacios de trabajo de IA. Validación manual de resultados.",
                    "Registro de incidencias con pasos de reproducción y comparación del resultado esperado con el observado.",
                ),
                OPERACIONES.for_role(
                    "Operaciones y soporte de sistemas",
                    "Detección de inconsistencias en productos y pedidos cargados en el sistema Morphi.",
                    "Diagnóstico de incidencias con terminales POS e impresoras y asistencia a usuarios.",
                ),
            ),
            education=(INFORMATICA,),
            projects=(
                Entry(
                    "Alaska Math Lab", detail="Aplicación web interactiva",
                    points=("Pruebas del evaluador de logaritmos con resultados de referencia y entradas fuera de dominio.",),
                    url="https://alaska45l.github.io/math/",
                ),
                Entry(
                    "Invariant.ar", detail="Aplicación web propia",
                    points=("Validación funcional de formularios, autenticación y persistencia de datos.",),
                    url="https://invariant.ar/",
                ),
            ),
            skills=("Validación de APIs REST y consultas SQL en PostgreSQL para contrastar datos.",),
            idiomas=INGLES_TECNICO,
            suggested_courses=(COURSES["qa"],),
            show_portfolio=True,
            show_github=True,
        ),
        CVProfile(
            code="CV_Soporte_IT",
            title="Soporte IT / Help Desk",
            accent="#36586A",
            emphasis=(
                "soporte a usuarios", "Windows y Linux", "diagnóstico de hardware y software",
                "redes locales", "terminales POS", "registro de incidencias", "agentes de IA",
            ),
            summary=(
                "Experiencia en soporte a usuarios y resolución de incidencias de equipos, aplicaciones "
                "y conectividad. Trabajo con Windows y Linux en equipos personales y comercios. "
                "Registro los pasos del diagnóstico y explico cómo retomar el trabajo."
            ),
            experience=(
                SOPORTE.for_role(
                    "Soporte a usuarios y mantenimiento",
                    "Diagnóstico de hardware y software en computadoras, notebooks, impresoras y periféricos.",
                    "Instalación y configuración de Windows y Linux, aplicaciones y cuentas de usuario.",
                    "Mantenimiento preventivo, recuperación de datos y puesta a punto de equipos.",
                    "Diagnóstico de redes locales y configuración de routers, switches y conectividad.",
                    "Armado y actualización de equipos según el uso, los componentes y el presupuesto.",
                ),
                OPERACIONES.for_role(
                    "Soporte interno a operaciones",
                    "Resolución de incidencias con terminales POS, impresoras fiscales y conectividad.",
                    "Mantenimiento básico de equipos y sistemas de caja y facturación.",
                    "Asistencia al personal para el uso de Morphi, la carga de pedidos y el trabajo en caja.",
                ),
                Entry(
                    "Diagnóstico y guías de resolución", detail="Práctica técnica independiente",
                    points=(
                        "Consulta de documentación técnica con agentes de IA y registro de hipótesis de diagnóstico en espacios de trabajo de IA.",
                        "Comprobación de los pasos en el equipo y redacción de guías para usuarios.",
                    ),
                ),
            ),
            education=(INFORMATICA,),
            skills=(
                "Sistemas principales: Windows 10/11 y Linux (Debian, Ubuntu y Fedora).",
                "Redes locales TCP/IP, routers e impresoras. Conocimientos complementarios de Windows Server.",
                "Registro de incidencias y comunicación de soluciones a usuarios.",
            ),
            idiomas=INGLES_TECNICO,
            suggested_courses=(COURSES["soporte"],),
        ),
        CVProfile(
            code="CV_FullStack",
            title="Desarrolladora Full Stack Junior",
            accent="#286359",
            emphasis=(
                "Go y PostgreSQL", "SvelteKit y TypeScript", "APIs REST", "autenticación", "Git",
                "Cloudflare Pages y Workers", "agentes de IA como Codex", "espacios de trabajo de IA",
            ),
            summary=(
                "Desarrollo aplicaciones web propias de punta a punta. Trabajo con Go y PostgreSQL "
                "en el backend, y con SvelteKit y TypeScript en la interfaz. Me ocupo de conectar "
                "ambas partes, probar los flujos y desplegar las aplicaciones."
            ),
            experience=(
                PROYECTOS_PROPIOS.for_role(
                    "Desarrollo web",
                    "Desarrollo de APIs REST y diseño de esquemas relacionales en PostgreSQL.",
                    "Implementación de autenticación y operaciones de alta, edición y consulta de registros.",
                    "Uso de agentes de IA como Codex para explorar repositorios, planificar cambios y preparar pruebas en espacios de trabajo de IA.",
                    "Revisión de diferencias en Git y ejecución de pruebas antes de desplegar.",
                    "Despliegue y mantenimiento de aplicaciones en Cloudflare Pages y Workers.",
                ),
            ),
            education=(INFORMATICA,),
            projects=(
                Entry(
                    "Invariant.ar", detail="Aplicación web", url="https://invariant.ar/",
                    points=(
                        "Integración de una interfaz SvelteKit y TypeScript con una API en Go y PostgreSQL.",
                        "Implementación de formularios, autenticación y persistencia de datos.",
                    ),
                ),
                Entry(
                    "Elixir Exclusive", detail="Aplicación web propia",
                    points=(
                        "Implementación de catálogo y panel para el alta y la edición de productos.",
                        "Integración de la API, la base de datos y la carga de imágenes para el catálogo.",
                    ),
                    url="https://github.com/Alaska45l/elixir",
                ),
            ),
            skills=("Conocimientos complementarios: Python para utilidades y Rust/Tauri para aplicaciones locales.",),
            idiomas=INGLES_TECNICO,
            suggested_courses=(COURSES["desarrollo"],),
            sections=("projects", "experience", "skills", "education", "idiomas"),
            show_portfolio=True,
            show_github=True,
        ),
    )
}

PROFILE_ALIASES = {
    "CV_Tech": "CV_IT_QA",
    "CV_Admin_IT": "CV_BackOffice",
    "CV_Hybrid": "CV_Ciencia",
    "CV_Front_Office": "CV_FrontOffice",
    "CV_Secretariado": "CV_FrontOffice",
    "CV_Recepcion": "CV_FrontOffice",
    "CV_Caja": "CV_Caja_Reposicion",
    "CV_CajaReposicion": "CV_Caja_Reposicion",
    "CV_Reposicion": "CV_Caja_Reposicion",
    "CV_Supermercado": "CV_Caja_Reposicion",
    "CV_Administracion": "CV_Atencion_Cliente",
    "CV_Manga_Anime": "CV_Atencion_Cliente",
    "CV_Comiqueria": "CV_Atencion_Cliente",
    "CV_Manga": "CV_Atencion_Cliente",
    "CV_Anime": "CV_Atencion_Cliente",
    "CV_Cafeteria": "CV_Barista",
    "CV_Mesera": "CV_Camarera",
    "CV_Moza": "CV_Camarera",
    "CV_Salon": "CV_Camarera",
}

DEFAULT_PROFILE = "CV_IT_QA"


def get_profile(perfil_cv: str | None) -> CVProfile:
    """Resuelve perfiles actuales y alias históricos."""
    return PROFILES.get(PROFILE_ALIASES.get(perfil_cv, perfil_cv), PROFILES[DEFAULT_PROFILE])

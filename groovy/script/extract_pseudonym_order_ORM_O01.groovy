import ca.uhn.hl7v2.DefaultHapiContext
import ca.uhn.hl7v2.model.Primitive
import ca.uhn.hl7v2.model.v25.message.ORM_O01
import ca.uhn.hl7v2.parser.EncodingCharacters
import ca.uhn.hl7v2.parser.Escape
import ca.uhn.hl7v2.parser.PipeParser
import org.apache.nifi.processor.io.OutputStreamCallback

import java.nio.charset.StandardCharsets

/**
 * OBX-5 als Klartext. Der Parser löst die HL7-Escapes (\S\ \T\ \R\ \E\ \F\)
 * bereits auf; encode() würde sie wieder einsetzen, aus "CAIRO^001" würde
 * "CAIRO\S\001" und so im DICOM-PatientName landen.
 */
String obxValue(obx) {
    def data = obx.getObservationValue(0).getData()
    if (data instanceof Primitive) {
        return ((Primitive) data).getValue()
    }
    return Escape.unescape(data.encode(), new EncodingCharacters('|' as char, '^~\\&'))
}

def flowFile = session.get()
if (flowFile == null) {
    return
}

// --------------------------------------------------
// 1. Read and parse HL7 ORM^O01
// --------------------------------------------------

def context = new DefaultHapiContext()

try {
    context.getParserConfiguration().setValidating(false)

    String hl7 = ""

    session.read(flowFile).withCloseable { input ->
        hl7 = input.getText("UTF-8")
    }

    PipeParser parser = context.getPipeParser()
    def parsed = parser.parse(hl7)

    if (!(parsed instanceof ORM_O01)) {
        throw new IllegalArgumentException(
                "Expected HL7 v2.5 ORM^O01 message"
        )
    }

    ORM_O01 message = (ORM_O01) parsed

    // Validate HL7 version (MSH-12)
    String hl7Version = message.getMSH()
            .getVersionID()
            .getVersionID()
            .getValue()

    if (hl7Version != "2.5") {
        throw new IllegalArgumentException(
                "Unsupported HL7 version: ${hl7Version}. Expected 2.5"
        )
    }

    // --------------------------------------------------
    // 2. Extract message-level information
    // --------------------------------------------------

    String messageControlId =
            message.getMSH()
                    .getMessageControlID()
                    .getValue()

    String patientId =
            message.getPATIENT()
                    .getPID()
                    .getPatientIdentifierList(0)
                    .getIDNumber()
                    .getValue()

    // --------------------------------------------------
    // 3. Prepare all output items before writing
    // --------------------------------------------------

    def items = []

    for (int i = 0; i < message.getORDERReps(); i++) {

        def order = message.getORDER(i)
        def detail = order.getORDER_DETAIL()

        String studyOrderId =
                order.getORC()
                        .getPlacerOrderNumber()
                        .getEntityIdentifier()
                        .getValue()

        // Extract observations by identifier.
        def observations = [:].withDefault { [] }

        for (int j = 0;
             j < detail.getOBSERVATIONReps();
             j++) {

            def obx = detail.getOBSERVATION(j).getOBX()

            String code =
                    obx.getObservationIdentifier()
                            .getIdentifier()
                            .getValue()

            String value = obxValue(obx)

            observations[code] << value
        }

        def single = { String key ->
            def values = observations[key]
                    .collect { it?.trim() }
                    .findAll { it }
                    .unique()

            if (values.size() != 1) {
                throw new IllegalArgumentException(
                        "Expected exactly one distinct value for ${key}, " +
                                "found ${values.size()}: ${values}"
                )
            }

            values[0]
        }

        String orderId = single("ORDER_ID")
        String projectId = single("PROJECT_ID")
        String pseudonymPid = single("PSEUDONYM_PID")
        String pseudonymName = single("PSEUDONYM_NAME")
        String sourcePacs = single("SOURCE_PACS")
        String destinationAet = single("DEST_AET")
        String sharepointUser = single("SHAREPOINT_USER")
        String sharepointEmail = single("SHAREPOINT_EMAIL")
        String studyUid = single("STUDY_UID")

        // Lieferung (dcma-order DELIVERY_*): fehlt DELIVERY_TYPE (ältere
        // Nachricht), gilt DOWNLOAD. Werte werden geprüft, weil StoreScu sie
        // per Expression Language als Ziel liest.
        def optionalSingle = { String key ->
            def values = observations[key]
                    .collect { it?.trim() }
                    .findAll { it }
                    .unique()
            if (values.size() > 1) {
                throw new IllegalArgumentException(
                        "Expected at most one distinct value for ${key}, " +
                                "found ${values.size()}: ${values}"
                )
            }
            values ? values[0] : null
        }

        String deliveryType = optionalSingle("DELIVERY_TYPE") ?: "DOWNLOAD"
        def deliveryAttributes = ["dcma.delivery.type": deliveryType]

        if (deliveryType == "DICOM_STORE") {
            String deliveryAet = single("DELIVERY_AET")
            String deliveryHost = single("DELIVERY_HOST")
            String deliveryPort = single("DELIVERY_PORT")

            if (!(deliveryAet ==~ /[A-Za-z0-9._-]{1,16}/)) {
                throw new IllegalArgumentException("Invalid DELIVERY_AET: ${deliveryAet}")
            }
            if (!(deliveryHost ==~ /[A-Za-z0-9]([A-Za-z0-9.-]{0,253}[A-Za-z0-9])?/)) {
                throw new IllegalArgumentException("Invalid DELIVERY_HOST: ${deliveryHost}")
            }
            if (!(deliveryPort ==~ /[0-9]{1,5}/)
                    || (deliveryPort as int) < 1
                    || (deliveryPort as int) > 65535) {
                throw new IllegalArgumentException("Invalid DELIVERY_PORT: ${deliveryPort}")
            }

            deliveryAttributes += [
                    "dcma.delivery.aet" : deliveryAet,
                    "dcma.delivery.host": deliveryHost,
                    "dcma.delivery.port": deliveryPort
            ]
            for (String key : ["DELIVERY_DIRECTORY", "DELIVERY_FOLDER"]) {
                if (optionalSingle(key) != null) {
                    throw new IllegalArgumentException("${key} is not allowed for DICOM_STORE")
                }
            }
        } else if (deliveryType == "DOWNLOAD") {
            for (String key : ["DELIVERY_AET", "DELIVERY_HOST", "DELIVERY_PORT",
                               "DELIVERY_DIRECTORY", "DELIVERY_FOLDER"]) {
                if (optionalSingle(key) != null) {
                    throw new IllegalArgumentException("${key} is not allowed for DOWNLOAD")
                }
            }
        } else if (deliveryType == "DIRECTORY") {
            // Externer Datenträger: nur Namen (Mount-Point und Ordner der Kohorte),
            // das Wurzelverzeichnis (/mnt) ist ein NiFi-Parameter. Geschrieben wird in
            // PERSIST_ORDER_FILES (write_external_drive_zip.groovy) nach dem Ziel aus
            // dcma-order (zip-target); die Attribute hier dienen Anzeige und Routing.
            for (String key : ["DELIVERY_AET", "DELIVERY_HOST", "DELIVERY_PORT"]) {
                if (optionalSingle(key) != null) {
                    throw new IllegalArgumentException("${key} is not allowed for DIRECTORY")
                }
            }
            String directory = single("DELIVERY_DIRECTORY")
            String folder = single("DELIVERY_FOLDER")
            if (!(directory ==~ /[A-Za-z0-9][A-Za-z0-9._-]{0,63}/) || directory.contains("..")) {
                throw new IllegalArgumentException("Invalid DELIVERY_DIRECTORY: ${directory}")
            }
            if (!(folder ==~ /[A-Za-z0-9]([A-Za-z0-9._-]{0,98}[A-Za-z0-9_-])?/) || folder.contains("..")) {
                throw new IllegalArgumentException("Invalid DELIVERY_FOLDER: ${folder}")
            }
            deliveryAttributes += [
                    "dcma.delivery.directory": directory,
                    "dcma.delivery.folder"   : folder
            ]
        } else {
            throw new IllegalArgumentException("Unsupported DELIVERY_TYPE: ${deliveryType}")
        }

        // Datumsversatz (dcma-order DATE_SHIFT_DAYS, Tage): fehlt er oder ist er 0,
        // bleibt dcma.date.shift.days ungesetzt und Pseudonymizer2 entfernt die
        // Daten wie bisher. Der Wert kommt nicht in Fehlermeldungen oder Logs.
        def dateShiftAttributes = [:]
        def dateShifts = observations["DATE_SHIFT_DAYS"]
                .collect { it?.trim() }
                .findAll { it }
                .unique()
        if (dateShifts.size() > 1) {
            throw new IllegalArgumentException("Expected at most one distinct value for DATE_SHIFT_DAYS")
        }
        String dateShift = dateShifts ? dateShifts[0] : null
        if (dateShift != null) {
            if (!(dateShift ==~ /[+-]?[0-9]{1,5}/)) {
                throw new IllegalArgumentException("Invalid DATE_SHIFT_DAYS: not a whole number")
            }
            int days = Integer.parseInt(dateShift)
            if (days < -36500 || days > 36500) {
                throw new IllegalArgumentException("Invalid DATE_SHIFT_DAYS: outside +/-36500 days")
            }
            if (days != 0) {
                dateShiftAttributes["dcma.date.shift.days"] = String.valueOf(days)
            }
        }

        // De-Identifikationsprofil (dcma-order DEID_PROFILE): nur der Name FULL,
        // MIDDLE oder LIGHT; die Tag-Listen stehen fest im Pseudonymizer2
        // (DeidProfile), damit eine Nachricht nie mehr behalten lässt als ein
        // freigegebenes Profil. Fehlt die OBX (ältere Nachricht), bleibt
        // dcma.deid.profile ungesetzt und der Pseudonymizer2 nimmt FULL. Ein
        // unbekannter Wert lehnt den ganzen Auftrag ab.
        def profileAttributes = [:]
        String deidProfile = optionalSingle("DEID_PROFILE")?.toUpperCase(Locale.ROOT)
        if (deidProfile != null) {
            if (!(deidProfile in ["FULL", "MIDDLE", "LIGHT"])) {
                throw new IllegalArgumentException("Invalid DEID_PROFILE: expected FULL, MIDDLE or LIGHT")
            }
            profileAttributes["dcma.deid.profile"] = deidProfile
        }

        def seriesUids = observations["SERIES_UID"]

        if (seriesUids.isEmpty()) {
            throw new IllegalArgumentException(
                    "No SERIES_UID provided for ${studyUid}"
            )
        }

        // Attributes shared by generated FlowFiles.
        def baseAttributes = [
                "dcma.order.id"          : orderId,
                "dcma.order.study.id"    : studyOrderId,
                "dcma.hl7.message.id"    : messageControlId,
                "dcma.project.id"        : projectId,
                "dcma.patient.id"        : patientId,
                "dcma.pseudonym.pid"     : pseudonymPid,
                "dcma.pseudonym.name"    : pseudonymName,
                "dcma.source.pacs"       : sourcePacs,
                "dcma.destination.aet"   : destinationAet,
                "dcma.study.uid"         : studyUid,
                "dcma.sharepoint.user"  : sharepointUser,
                "dcma.sharepoint.email" : sharepointEmail,
                "mime.type"              : "text/csv"
        ] + deliveryAttributes + dateShiftAttributes + profileAttributes

        // One FlowFile per Study/Series combination.
        for (String seriesUid : seriesUids) {

                if (!seriesUid?.trim()) {
                    throw new IllegalArgumentException(
                            "Empty SERIES_UID for ${studyUid}"
                    )
                }

                items << [
                        content    : "${studyUid},${seriesUid}",
                        attributes : baseAttributes + [
                                "dcma.series.uid" : seriesUid
                        ]
                ]
            }

    }

    if (items.isEmpty()) {
        throw new IllegalArgumentException(
                "No DICOM studies in ORM message"
        )
    }

    // --------------------------------------------------
    // 4. Create NiFi FlowFiles
    // --------------------------------------------------

    for (def item : items) {

        def child = session.create(flowFile)

        byte[] content =
                item.content.getBytes(StandardCharsets.UTF_8)

        child = session.write(
                child,
                { output ->
                    output.write(content)
                } as OutputStreamCallback
        )

        child = session.putAllAttributes(
                child,
                item.attributes
        )

        session.transfer(child, REL_SUCCESS)
    }

    // Remove original HL7 FlowFile after splitting.
    session.remove(flowFile)

} catch (Exception e) {

    log.error("Failed to process HL7 ORM message: {}", [e.message] as Object[])

    // No partial output: ExecuteGroovyScript ("transfer to failure") removes
    // all series FlowFiles created above and routes the HL7 FlowFile alone to
    // "failure".
    // No session.rollback(): it returns the FlowFile to the input queue
    // unpenalized (endless loop) and the Failure Strategy can no longer route
    // it. Rethrowing lets ExecuteGroovyScript ("transfer to failure") discard
    // the FlowFiles created here and route the original to "failure" with
    // ERROR_MESSAGE / ERROR_STACKTRACE.
    throw e

} finally {
    context.close()
}

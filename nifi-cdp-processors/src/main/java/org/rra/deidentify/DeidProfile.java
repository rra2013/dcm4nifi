package org.rra.deidentify;

import org.dcm4che3.data.Code;
import org.dcm4che3.data.ElementDictionary;
import org.dcm4che3.dcmr.DeIdentificationMethod;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;

/**
 * De-identification profiles of DCMA ("Konzept: De-Identifikationsprofile für
 * DCMA", tag list in the Excel "DICOM_Tags_Confidentiality_Options_ISDS").
 *
 * <p>A profile only adds tags that are kept on top of the Basic Profile; the
 * de-identification itself does not change. MIDDLE keeps more than FULL,
 * LIGHT more than MIDDLE. Dates and times are never part of a profile, they
 * are handled by the date shift only.</p>
 *
 * <p>The tag lists are the binding ones: dcma-order only sends the profile
 * name (HL7 OBX DEID_PROFILE), so an order can never keep more than an
 * approved profile.</p>
 *
 * <p>The codes are written to DeidentificationMethodCodeSequence (0012,0064)
 * in addition to 113100 (and 113107 with date shift). 113105 Clean
 * Descriptors is not used: descriptions are kept unchecked (deliberate
 * deviation, see the concept).</p>
 */
public enum DeidProfile {

    /** Basic Profile, as before. */
    FULL(List.of(), List.of()),

    /** Patient characteristics, descriptions, device. */
    MIDDLE(List.of(
            // Retain Patient Characteristics Option (113108)
            "PatientAge",
            "PatientSex",
            "PatientSize",
            "PatientWeight",
            "PregnancyStatus",
            // Descriptions, kept unchecked (deliberate deviation: PS3.15 only knows Clean Descriptors)
            "StudyDescription",
            "SeriesDescription",
            "ProtocolName",
            // Retain Device Identity Option (113109), only these two tags
            "StationName",
            "DeviceSerialNumber"),
            List.of(DeIdentificationMethod.RetainPatientCharacteristicsOption,
                    DeIdentificationMethod.RetainDeviceIdentityOption)),

    /** MIDDLE plus institution and procedure. */
    LIGHT(concat(MIDDLE.retained, List.of(
            // Retain Institution Identity Option (113112)
            "InstitutionName",
            "InstitutionalDepartmentName",
            // Descriptions, kept unchecked (deliberate deviation)
            "RequestedProcedureDescription",
            "PerformedProcedureStepDescription",
            "ContrastBolusAgent")),
            concat(MIDDLE.codes, List.of(DeIdentificationMethod.RetainInstitutionIdentityOption)));

    private final List<String> retained;
    private final List<Code> codes;

    DeidProfile(List<String> retained, List<Code> codes) {
        ElementDictionary dict = ElementDictionary.getStandardElementDictionary();
        for (String keyword : retained) {
            if (dict.tagForKeyword(keyword) < 0) {
                throw new IllegalStateException("Unknown DICOM keyword in profile: " + keyword);
            }
        }
        this.retained = Collections.unmodifiableList(retained);
        this.codes = Collections.unmodifiableList(codes);
    }

    /** DICOM keywords of the tags this profile keeps in addition to the Basic Profile. */
    public List<String> retained() {
        return retained;
    }

    /** Codes (CID 7050) for (0012,0064) in addition to the Basic Profile and the date shift. */
    public List<Code> codes() {
        return codes;
    }

    /**
     * Profile from a FlowFile attribute or HL7 value. Empty or {@code null}
     * means FULL (orders without profile, e.g. from before the profiles).
     *
     * @throws IllegalArgumentException for an unknown name; never "keep more"
     */
    public static DeidProfile of(String name) {
        if (name == null || name.isBlank()) {
            return FULL;
        }
        String value = name.trim().toUpperCase(Locale.ROOT);
        for (DeidProfile profile : values()) {
            if (profile.name().equals(value)) {
                return profile;
            }
        }
        throw new IllegalArgumentException("Unknown de-identification profile: " + name.trim());
    }

    private static <T> List<T> concat(List<T> a, List<T> b) {
        List<T> all = new ArrayList<>(a);
        all.addAll(b);
        return all;
    }
}

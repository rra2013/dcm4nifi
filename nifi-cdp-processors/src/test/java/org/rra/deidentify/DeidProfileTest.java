package org.rra.deidentify;

import org.dcm4che3.data.Attributes;
import org.dcm4che3.data.Sequence;
import org.dcm4che3.data.Tag;
import org.dcm4che3.data.VR;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;

/** DCMA de-identification profiles FULL, MIDDLE and LIGHT. */
public class DeidProfileTest {

    private static Attributes sample() {
        Attributes a = new Attributes();
        a.setString(Tag.SOPClassUID, VR.UI, "1.2.840.10008.5.1.4.1.1.2");
        a.setString(Tag.StudyInstanceUID, VR.UI, "1.2.3.4");
        a.setString(Tag.SeriesInstanceUID, VR.UI, "1.2.3.4.5");
        a.setString(Tag.SOPInstanceUID, VR.UI, "1.2.3.4.5.6");
        a.setString(Tag.PatientID, VR.LO, "0001234567");
        a.setString(Tag.PatientName, VR.PN, "Muster^Hans");
        a.setString(Tag.PatientBirthDate, VR.DA, "19700615");
        a.setString(Tag.PatientAge, VR.AS, "049Y");
        a.setString(Tag.PatientSex, VR.CS, "M");
        a.setString(Tag.PatientSize, VR.DS, "1.80");
        a.setString(Tag.PatientWeight, VR.DS, "82");
        a.setInt(Tag.PregnancyStatus, VR.US, 4);
        a.setString(Tag.StudyDescription, VR.LO, "CT Thorax");
        a.setString(Tag.SeriesDescription, VR.LO, "Thorax 1.0 B70f");
        a.setString(Tag.ProtocolName, VR.LO, "Thorax Routine");
        a.setString(Tag.StationName, VR.SH, "CT01");
        a.setString(Tag.DeviceSerialNumber, VR.LO, "12345");
        a.setString(Tag.InstitutionName, VR.LO, "Inselspital");
        a.setString(Tag.InstitutionalDepartmentName, VR.LO, "Radiologie");
        a.setString(Tag.RequestedProcedureDescription, VR.LO, "CT Thorax mit KM");
        a.setString(Tag.PerformedProcedureStepDescription, VR.LO, "CT Thorax");
        a.setString(Tag.ContrastBolusAgent, VR.LO, "Iomeron");
        a.setString(Tag.StudyDate, VR.DA, "20200101");
        a.setString(Tag.StudyTime, VR.TM, "101500");
        a.setString(Tag.ImageComments, VR.LT, "Kontrolle Meier");
        return a;
    }

    private static Attributes deidentify(DeidProfile profile, int shift) {
        return new Deidentify().deidentifyAttributes(sample(), "", profile, "PS-1", "PS^1", shift);
    }

    private static List<String> codes(Attributes a) {
        List<String> codes = new ArrayList<>();
        for (Attributes item : a.getSequence(Tag.DeidentificationMethodCodeSequence)) {
            codes.add(item.getString(Tag.CodeValue));
        }
        return codes;
    }

    @Test
    public void lightKeepsMoreThanMiddleAndMiddleMoreThanFull() {
        Assertions.assertTrue(DeidProfile.FULL.retained().isEmpty());
        Assertions.assertEquals(10, DeidProfile.MIDDLE.retained().size());
        Assertions.assertEquals(15, DeidProfile.LIGHT.retained().size());
        Assertions.assertTrue(DeidProfile.LIGHT.retained().containsAll(DeidProfile.MIDDLE.retained()));
    }

    @Test
    public void profileNames() {
        Assertions.assertEquals(DeidProfile.FULL, DeidProfile.of(null));
        Assertions.assertEquals(DeidProfile.FULL, DeidProfile.of(" "));
        Assertions.assertEquals(DeidProfile.MIDDLE, DeidProfile.of("middle"));
        Assertions.assertEquals(DeidProfile.LIGHT, DeidProfile.of(" LIGHT "));
        Assertions.assertThrows(IllegalArgumentException.class, () -> DeidProfile.of("NONE"));
        Assertions.assertThrows(IllegalArgumentException.class, () -> DeidProfile.of("PatientName"));
    }

    @Test
    public void fullKeepsNoneOfTheProfileTags() {
        Attributes out = deidentify(DeidProfile.FULL, 0);
        for (String keyword : DeidProfile.LIGHT.retained()) {
            int tag = org.dcm4che3.data.ElementDictionary.getStandardElementDictionary().tagForKeyword(keyword);
            String value = out.getString(tag, "");
            Assertions.assertFalse(sample().getString(tag).equals(value), keyword + " must not be kept in FULL");
        }
        Assertions.assertEquals(List.of("113100"), codes(out));
    }

    @Test
    public void middleKeepsPatientCharacteristicsDescriptionsAndDevice() {
        Attributes out = deidentify(DeidProfile.MIDDLE, 0);
        Assertions.assertEquals("049Y", out.getString(Tag.PatientAge));
        Assertions.assertEquals("M", out.getString(Tag.PatientSex));
        Assertions.assertEquals("1.80", out.getString(Tag.PatientSize));
        Assertions.assertEquals("82", out.getString(Tag.PatientWeight));
        Assertions.assertEquals(4, out.getInt(Tag.PregnancyStatus, 0));
        Assertions.assertEquals("CT Thorax", out.getString(Tag.StudyDescription));
        Assertions.assertEquals("Thorax 1.0 B70f", out.getString(Tag.SeriesDescription));
        Assertions.assertEquals("Thorax Routine", out.getString(Tag.ProtocolName));
        Assertions.assertEquals("CT01", out.getString(Tag.StationName));
        Assertions.assertEquals("12345", out.getString(Tag.DeviceSerialNumber));
        // only LIGHT
        Assertions.assertNotEquals("Inselspital", out.getString(Tag.InstitutionName));
        Assertions.assertFalse(out.contains(Tag.InstitutionalDepartmentName));
        Assertions.assertNotEquals("Iomeron", out.getString(Tag.ContrastBolusAgent, ""));
        // never
        Assertions.assertEquals("PS-1", out.getString(Tag.PatientID));
        Assertions.assertNull(out.getString(Tag.PatientBirthDate));
        Assertions.assertFalse(out.contains(Tag.ImageComments));
        Assertions.assertNotEquals("20200101", out.getString(Tag.StudyDate));
        Assertions.assertEquals(List.of("113100", "113108", "113109"), codes(out));
    }

    @Test
    public void lightKeepsAlsoInstitutionAndProcedure() {
        Attributes out = deidentify(DeidProfile.LIGHT, 0);
        Assertions.assertEquals("049Y", out.getString(Tag.PatientAge));
        Assertions.assertEquals("Inselspital", out.getString(Tag.InstitutionName));
        Assertions.assertEquals("Radiologie", out.getString(Tag.InstitutionalDepartmentName));
        Assertions.assertEquals("CT Thorax mit KM", out.getString(Tag.RequestedProcedureDescription));
        Assertions.assertEquals("CT Thorax", out.getString(Tag.PerformedProcedureStepDescription));
        Assertions.assertEquals("Iomeron", out.getString(Tag.ContrastBolusAgent));
        Assertions.assertFalse(out.contains(Tag.ImageComments));
        Assertions.assertEquals(List.of("113100", "113108", "113109", "113112"), codes(out));
    }

    @Test
    public void dateShiftAddsItsCodeInEveryProfile() {
        for (DeidProfile profile : DeidProfile.values()) {
            Attributes out = deidentify(profile, -42);
            Assertions.assertTrue(codes(out).contains("113107"), profile.name());
            Assertions.assertEquals("20191120", out.getString(Tag.StudyDate), profile.name());
            Assertions.assertEquals("101500", out.getString(Tag.StudyTime), profile.name());
            Assertions.assertEquals("MODIFIED", out.getString(Tag.LongitudinalTemporalInformationModified));
        }
        // PS3.15: with Modified Dates the age goes, unless Retain Patient Characteristics
        Assertions.assertFalse(deidentify(DeidProfile.FULL, -42).contains(Tag.PatientAge));
        Assertions.assertEquals("049Y", deidentify(DeidProfile.MIDDLE, -42).getString(Tag.PatientAge));
    }

    @Test
    public void methodNamesProfileAndKeptTagsWithinLoLength() {
        Attributes out = new Deidentify().deidentifyAttributes(sample(), "StudyDate", DeidProfile.LIGHT,
                "PS-1", "PS^1", 0);
        String[] methods = out.getStrings(Tag.DeidentificationMethod);
        Assertions.assertEquals("Basic Application Confidentiality Profile", methods[0]);
        Assertions.assertTrue(List.of(methods).contains("DCMA profile LIGHT"));
        String all = String.join(" ", methods);
        for (String keyword : DeidProfile.LIGHT.retained()) {
            Assertions.assertTrue(all.contains(keyword), keyword);
        }
        Assertions.assertTrue(all.contains("StudyDate"), "fixed flow list is recorded too");
        for (String method : methods) {
            Assertions.assertTrue(method.length() <= DcmDeIdentifier.LO_MAX, method);
            Assertions.assertFalse(method.contains("\\"), method);
        }
        Assertions.assertEquals("YES", out.getString(Tag.PatientIdentityRemoved));
    }

    @Test
    public void fullWithoutFlowListOnlyNamesTheProfile() {
        String[] methods = deidentify(DeidProfile.FULL, 0).getStrings(Tag.DeidentificationMethod);
        Assertions.assertArrayEquals(
                new String[]{"Basic Application Confidentiality Profile", "DCMA profile FULL"}, methods);
    }

    @Test
    public void withoutProfileAsBefore() {
        Attributes out = new Deidentify().deidentifyAttributes(sample(), "", "PS-1", "PS^1", 0);
        Assertions.assertArrayEquals(new String[]{"Basic Application Confidentiality Profile"},
                out.getStrings(Tag.DeidentificationMethod));
        Assertions.assertFalse(out.contains(Tag.PatientAge));
    }

    @Test
    public void keptTagsKeepAllValuesAndSequences() {
        Attributes in = sample();
        in.setString(Tag.OtherPatientIDs, VR.LO, "A", "B", "C");
        Sequence sq = in.newSequence(Tag.ReferencedPatientPhotoSequence, 1);
        Attributes item = new Attributes();
        item.setString(Tag.CodeMeaning, VR.LO, "Foto");
        sq.add(item);
        Attributes out = new Deidentify().deidentifyAttributes(in,
                "OtherPatientIDs, ReferencedPatientPhotoSequence", DeidProfile.FULL, "PS-1", "PS^1", 0);
        Assertions.assertArrayEquals(new String[]{"A", "B", "C"}, out.getStrings(Tag.OtherPatientIDs),
                "all values of a multi-valued tag, not only the first");
        Assertions.assertEquals("Foto",
                out.getSequence(Tag.ReferencedPatientPhotoSequence).get(0).getString(Tag.CodeMeaning));
    }
}

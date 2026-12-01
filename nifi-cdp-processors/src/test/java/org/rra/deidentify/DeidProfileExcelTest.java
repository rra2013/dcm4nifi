package org.rra.deidentify;

import org.dcm4che3.data.Attributes;
import org.dcm4che3.data.ElementDictionary;
import org.dcm4che3.data.Sequence;
import org.dcm4che3.data.Tag;
import org.dcm4che3.data.VR;
import org.dcm4che3.data.Value;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Every tag of the Excel "DICOM_Tags_Confidentiality_Options_ISDS" (exported to
 * src/test/resources/deid/dicom-tag-profiles.csv) against the code: for each
 * profile without date shift (columns FULL, MIDDLE, LIGHT) and with date shift
 * (column "Date Shift"; "wie Profil" = as the profile).
 *
 * <p>Each tag is put alone into a data set with a typical value of its VR and
 * de-identified; the result is classified as X (removed), Z (empty), D (other
 * value), U (other UID), K (unchanged), "K (verschoben)" (date shifted) or
 * "K (Uhrzeit unverändert)" (time kept with date shift).</p>
 */
public class DeidProfileExcelTest {

    private static final String CSV = "src/test/resources/deid/dicom-tag-profiles.csv";
    private static final ElementDictionary DICT = ElementDictionary.getStandardElementDictionary();
    private static final int SHIFT = -42;
    private static final String DA = "20200115";
    private static final String DT = "20200115101530";
    private static final String TM = "101530";
    private static final byte[] BYTES = {1, 2, 3, 4};
    private static final Pattern TAG = Pattern.compile("\\(?([0-9A-Fa-f]{4}),([0-9A-Fa-f]{4})\\)?");

    /** Rows set by the code itself, not by the action table. */
    private static final List<Integer> SET_BY_DEIDENTIFIER = List.of(Tag.DeidentificationMethod);

    /**
     * Known differences between Excel and code, with the reason. Issuer of
     * Patient ID: Deidentify sets it to "IDSC_DCMA" after the de-identification
     * (Excel: X); to be corrected in the Excel.
     */
    private static final Map<Integer, String> CODE_DIFFERS = Map.of(Tag.IssuerOfPatientID, "D");

    private record Row(int tag, String name, String full, String middle, String light, String dateShift) {
        String profile(DeidProfile profile) {
            return switch (profile) {
                case FULL -> full;
                case MIDDLE -> middle;
                case LIGHT -> light;
            };
        }
    }

    private static List<Row> rows() throws IOException {
        List<Row> rows = new ArrayList<>();
        int skipped = 0;
        for (String line : Files.readAllLines(Paths.get(CSV), StandardCharsets.UTF_8)) {
            if (line.startsWith("#") || line.startsWith("Tag;") || line.isBlank()) {
                continue;
            }
            String[] f = line.split(";", -1);
            Matcher m = TAG.matcher(f[0].trim());
            if (!m.matches()) {
                skipped++; // repeating groups (50xx,xxxx), (60xx,eeee) and "private attributes"
                continue;
            }
            int tag = (int) Long.parseLong(m.group(1) + m.group(2), 16);
            rows.add(new Row(tag, f[1], f[3], f[4], f[5], f[6]));
        }
        Assertions.assertEquals(4, skipped, "only the repeating groups and private attributes are skipped");
        Assertions.assertTrue(rows.size() > 600, "Excel export incomplete: " + rows.size() + " rows");
        return rows;
    }

    private static void put(Attributes a, int tag, VR vr) {
        switch (vr) {
            case SQ -> {
                Sequence sq = a.newSequence(tag, 1);
                Attributes item = new Attributes();
                item.setString(Tag.CodeMeaning, VR.LO, "Meier");
                item.setString(Tag.CodeValue, VR.SH, "X1");
                sq.add(item);
            }
            case OB, OW, OD, OF, OL, OV, UN -> a.setBytes(tag, vr, BYTES);
            case DA -> a.setString(tag, vr, DA);
            case DT -> a.setString(tag, vr, DT);
            case TM -> a.setString(tag, vr, TM);
            case UI -> a.setString(tag, vr, "1.2.3.4.5.6.7");
            case AS -> a.setString(tag, vr, "049Y");
            case DS, FL, FD -> a.setString(tag, vr, "70.5");
            case IS, US, SS, UL, SL, UV, SV -> a.setString(tag, vr, "3");
            case AT -> a.setInt(tag, vr, Tag.PatientName);
            case CS -> a.setString(tag, vr, "VALUE1");
            case AE -> a.setString(tag, vr, "MEIERAE");
            case PN -> a.setString(tag, vr, "Meier^Hans");
            default -> a.setString(tag, vr, "Meier Hans 1");
        }
    }

    private static String classify(Attributes before, Attributes out, int tag, VR vr, int shift) {
        if (!out.contains(tag)) {
            return "X";
        }
        if (vr == VR.SQ) {
            Sequence sq = out.getSequence(tag);
            return sq == null || sq.isEmpty() ? "Z" : "K";
        }
        Object value = out.getValue(tag);
        if (value == null || (value instanceof Value v && v.isEmpty()) || (value instanceof byte[] b && b.length == 0)) {
            return "Z";
        }
        if (vr.isInlineBinary() || vr == VR.UN) {
            byte[] bytes = out.getSafeBytes(tag);
            if (bytes == null || bytes.length == 0) {
                return "Z";
            }
            return Arrays.equals(bytes, BYTES) ? "K" : "D";
        }
        String now = out.getString(tag, "");
        String orig = before.getString(tag, "");
        if (now.isEmpty()) {
            return "Z";
        }
        if (now.equals(orig)) {
            return vr == VR.TM && shift != 0 ? "K (Uhrzeit unverändert)" : "K";
        }
        if (shift != 0 && vr == VR.DA && now.equals(DateShifter.shiftDA(orig, shift))) {
            return "K (verschoben)";
        }
        if (shift != 0 && vr == VR.DT && now.equals(DateShifter.shiftDT(orig, shift))) {
            return "K (verschoben)";
        }
        return vr == VR.UI ? "U" : "D";
    }

    private static String actual(int tag, DeidProfile profile, int shift) {
        VR vr = DICT.vrOf(tag);
        Attributes a = new Attributes();
        a.setString(Tag.PatientID, VR.LO, "0001234567");
        put(a, tag, vr);
        Attributes before = new Attributes(a);
        Attributes out = new Deidentify().deidentifyAttributes(a, "", profile, false, shift);
        return classify(before, out, tag, vr, shift);
    }

    @Test
    public void everyTagIsHandledAsInTheExcel() throws IOException {
        List<String> differences = new ArrayList<>();
        int checked = 0;
        for (Row row : rows()) {
            if (SET_BY_DEIDENTIFIER.contains(row.tag())) {
                continue;
            }
            for (DeidProfile profile : DeidProfile.values()) {
                String withoutShift = CODE_DIFFERS.getOrDefault(row.tag(), row.profile(profile));
                String withShift = "wie Profil".equals(row.dateShift()) ? withoutShift : row.dateShift();
                String got = actual(row.tag(), profile, 0);
                if (!withoutShift.equals(got)) {
                    differences.add(String.format("%s %s %s: Excel %s, code %s",
                            profile, row.name(), DICT.keywordOf(row.tag()), withoutShift, got));
                }
                String gotShifted = actual(row.tag(), profile, SHIFT);
                if (!withShift.equals(gotShifted)) {
                    differences.add(String.format("%s with date shift %s %s: Excel %s, code %s",
                            profile, row.name(), DICT.keywordOf(row.tag()), withShift, gotShifted));
                }
                checked++;
            }
        }
        Assertions.assertTrue(checked > 1800, "too few checks: " + checked);
        Assertions.assertTrue(differences.isEmpty(),
                differences.size() + " differences between Excel and code:\n" + String.join("\n", differences));
    }

    @Test
    public void profileTagsAreTheKTagsOfTheExcel() throws IOException {
        for (DeidProfile profile : DeidProfile.values()) {
            List<String> excel = new ArrayList<>();
            for (Row row : rows()) {
                if ("K".equals(row.profile(profile))) {
                    excel.add(DICT.keywordOf(row.tag()));
                }
            }
            List<String> code = new ArrayList<>(profile.retained());
            excel.sort(null);
            code.sort(null);
            Assertions.assertEquals(excel, code, profile + ": tags with K in the Excel");
        }
    }
}

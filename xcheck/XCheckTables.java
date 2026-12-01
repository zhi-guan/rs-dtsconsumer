import recordprocessor.FieldValue;

import java.io.BufferedReader;
import java.io.FileReader;
import java.io.PrintWriter;

/**
 * Exhaustive checks for the two value conversions that depend on JDK internals:
 *   charsets <in> <out>     : FieldValue(encoding=cs).toString() for each "cs hexbytes" line
 *   doubles  <in> <out>     : Double.toString for each hex bit pattern in <in>
 * Output format must match xcheck_tables in src/xcheck.rs.
 */
public class XCheckTables {

    static String hex(String s) {
        StringBuilder b = new StringBuilder();
        s.codePoints().forEach(c -> b.append(Integer.toHexString(c)).append(' '));
        return b.toString().trim();
    }

    static String decode(String cs, byte[] bytes) {
        try {
            FieldValue v = new FieldValue();
            v.setEncoding(cs);
            v.setValue(bytes);
            return hex(v.toString());
        } catch (Throwable t) {
            return "ERR";
        }
    }

    public static void main(String[] args) throws Exception {
        if (args[0].equals("charsets")) {
            try (BufferedReader in = new BufferedReader(new java.io.InputStreamReader(new java.io.FileInputStream(args[1]), "UTF-8"));
                 PrintWriter out = new PrintWriter(args[2], "UTF-8")) {
                String line;
                while ((line = in.readLine()) != null) {
                    int sp = line.lastIndexOf(' ');
                    String cs = line.substring(0, sp);
                    String hx = line.substring(sp + 1);
                    byte[] bytes = new byte[hx.length() / 2];
                    for (int i = 0; i < bytes.length; i++) bytes[i] = (byte) Integer.parseInt(hx.substring(2 * i, 2 * i + 2), 16);
                    out.print(line + " " + decode(cs, bytes) + "\n");
                }
            }
        } else {
            try (BufferedReader in = new BufferedReader(new FileReader(args[1]));
                 PrintWriter out = new PrintWriter(args[2], "UTF-8")) {
                String line;
                while ((line = in.readLine()) != null) {
                    double d = Double.longBitsToDouble(Long.parseUnsignedLong(line, 16));
                    out.print(line + " " + Double.toString(d) + "\n");
                }
            }
        }
    }
}

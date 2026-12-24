package gdelt;
import java.io.*;
import java.nio.file.Files;
import org.apache.hadoop.fs.*;
import org.apache.hadoop.fs.permission.FsPermission;

/** Local checkpoint files inherit the project directory's Windows ACL.
 * Use Java directory enumeration where Hadoop expects native winutils. */
public final class WindowsLocal extends RawLocalFileSystem {
    @Override protected boolean mkOneDirWithMode(Path path, File file, FsPermission mode) {
        return file.mkdir() || file.isDirectory();
    }
    @Override protected OutputStream createOutputStreamWithMode(Path path, boolean append, FsPermission mode) throws IOException {
        return new FileOutputStream(pathToFile(path), append);
    }
    @Override public FileStatus[] listStatus(Path path) throws IOException {
        File dir = pathToFile(path);
        if (!dir.isDirectory()) return new FileStatus[]{getFileStatus(path)};
        File[] children = dir.listFiles();
        if (children == null) throw new IOException("Cannot list " + dir);
        java.util.List<FileStatus> out = new java.util.ArrayList<>();
        for (File f : children) {
            try { out.add(getFileStatus(new Path(f.toURI()))); }
            catch (FileNotFoundException gone) { /* concurrent checkpoint cleanup */ }
        }
        return out.toArray(new FileStatus[0]);
    }
}

package com.p2p.peer.web;

import org.springframework.stereotype.Component;

import javax.swing.JFileChooser;
import javax.swing.SwingUtilities;
import java.awt.GraphicsEnvironment;
import java.io.File;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

/**
 * 在 Peer 所在电脑上弹出系统目录选择框。
 *
 * 浏览器出于安全限制无法提供本地绝对路径，所以由 Peer 后端（本机进程）弹窗，
 * 用户选完目录后直接把绝对路径加入共享列表。
 */
@Component
public class DirectoryChooserService {

    public Optional<String> chooseDirectory(String title) {
        if (GraphicsEnvironment.isHeadless()) {
            throw new IllegalStateException("当前运行环境没有图形界面，请手动输入目录路径");
        }
        AtomicReference<File> selected = new AtomicReference<>();
        try {
            SwingUtilities.invokeAndWait(() -> {
                JFileChooser chooser = new JFileChooser();
                chooser.setDialogTitle(title);
                chooser.setFileSelectionMode(JFileChooser.DIRECTORIES_ONLY);
                chooser.setAcceptAllFileFilterUsed(false);
                if (chooser.showOpenDialog(null) == JFileChooser.APPROVE_OPTION) {
                    selected.set(chooser.getSelectedFile());
                }
            });
        } catch (Exception e) {
            throw new IllegalStateException("打开目录选择框失败：" + e.getMessage(), e);
        }
        return Optional.ofNullable(selected.get()).map(File::getAbsolutePath);
    }
}
